"""Write fake MTGA draft log events to data/Player.log for end-to-end testing.

Emits realistic draft log lines covering all supported MTGA draft formats.

The pod is a real 8-seat draft (configurable with --seats): every round deals one
pack per seat, each pick removes a card from every pack in the pod, and packs pass
left in pack 1, right in pack 2, left in pack 3. Only the player's seat is written
to the log — real MTGA logs never contain other seats' packs or picks.

Usage:
    .venv/bin/python scripts/mock_draft_log.py [set_code] [--format quick|premier|traditional|autopick|picktwo]

    e.g.  .venv/bin/python scripts/mock_draft_log.py fin
          .venv/bin/python scripts/mock_draft_log.py mkm --format premier
          .venv/bin/python scripts/mock_draft_log.py fin --format picktwo --pack-size 8

Formats:
  quick        — Quick Draft / BotDraft: Shape C packs + BotDraft_DraftPick lines
  premier      — Premier Draft (default): Event_Join start + Shape A P1P1 + Shape B subsequent + V2 pick
  traditional  — Traditional Draft: Event_Join start + Shape A P1P1 + Shape B subsequent + V1 pick
  autopick     — Auto-pick simulation: Event_Join start + Shape D (LogBusinessEvents) combined lines
  picktwo      — Pick Two Draft: EventJoin start + Shape B packs + GrpIds array picks (2 per pack)

This exercises the full pipeline:
  log file → watchdog → log_consumer → DraftState → render_pack_html → SSE → browser
"""

import argparse
import json
import random
import sqlite3
import subprocess
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

LOG_PATH = Path(__file__).resolve().parent.parent / "data" / "Player.log"
DB_PATH = Path(__file__).parent.parent / "data" / "mtga_collection.db"
SCRIPT_DIR = Path(__file__).resolve().parent

FORMATS = ["quick", "premier", "traditional", "autopick", "picktwo"]
ROUNDS = 3
DEFAULT_SEATS = 8
DEFAULT_PACK_SIZE = 14


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Emit fake MTGA draft log events")
    parser.add_argument("set_code", nargs="?", default="fin", help="Set code (e.g. fin, mkm)")
    parser.add_argument(
        "--format",
        dest="fmt",
        choices=FORMATS,
        default="premier",
        help="Draft format to simulate (default: premier)",
    )
    parser.add_argument(
        "--auto",
        action="store_true",
        help="Run automatically without waiting for Enter (for CI/testing)",
    )
    parser.add_argument(
        "--verify-advisor",
        action="store_true",
        help="Run scripts/advisor_smoke.py after the draft and propagate its exit code",
    )
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="Prompt to manually pick each card instead of auto-picking",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Seed the RNG for reproducible packs and picks",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Re-parse the written log with the draft scanner and assert the resulting state",
    )
    parser.add_argument(
        "--seats",
        type=int,
        default=DEFAULT_SEATS,
        help=f"Seats in the pod (default: {DEFAULT_SEATS})",
    )
    parser.add_argument(
        "--pack-size",
        type=int,
        default=DEFAULT_PACK_SIZE,
        help=f"Cards per pack and picks per round (default: {DEFAULT_PACK_SIZE})",
    )
    ns = parser.parse_args(argv)
    if ns.seats < 2:
        parser.error("--seats must be at least 2")
    if ns.pack_size < 1:
        parser.error("--pack-size must be at least 1")
    if ns.fmt == "picktwo" and ns.pack_size < 2:
        parser.error("--pack-size must be at least 2 for picktwo")
    return ns


def get_cards_by_rarity(set_code: str) -> dict[str, list[int]]:
    db = sqlite3.connect(str(DB_PATH))
    rows = db.execute(
        "SELECT arena_id, rarity FROM cards WHERE set_code = ? AND rarity IN ('mythic', 'rare', 'uncommon', 'common')",
        (set_code,),
    ).fetchall()
    db.close()
    by_rarity: dict[str, list[int]] = {"mythic": [], "rare": [], "uncommon": [], "common": []}
    for arena_id, rarity in rows:
        r = rarity.lower()
        if r in by_rarity:
            by_rarity[r].append(arena_id)
    for r in by_rarity:
        if not by_rarity[r]:
            print(f"Warning: no {r} cards found for set '{set_code}'", file=sys.stderr)
    return by_rarity


_card_meta_cache: dict[int, dict] = {}


def get_card_meta(arena_id: int) -> dict:
    """Look up card metadata for display during interactive picks."""
    if arena_id in _card_meta_cache:
        return _card_meta_cache[arena_id]
    db = sqlite3.connect(str(DB_PATH))
    row = db.execute(
        "SELECT arena_id, name, colors, type_line, mana_cost, cmc, oracle_text, set_code, rarity, image_uri_front "
        "FROM cards WHERE arena_id = ?",
        (arena_id,),
    ).fetchone()
    db.close()
    if not row:
        result = {
            "arena_id": arena_id,
            "name": f"Card {arena_id}",
            "colors": "",
            "type_line": "",
            "mana_cost": "",
            "cmc": 0,
            "oracle_text": "",
            "set_code": "",
            "rarity": "",
            "image_uri_front": "",
        }
    else:
        result = {
            "arena_id": row[0],
            "name": row[1],
            "colors": row[2],
            "type_line": row[3],
            "mana_cost": row[4],
            "cmc": row[5],
            "oracle_text": row[6],
            "set_code": row[7],
            "rarity": row[8],
            "image_uri_front": row[9],
        }
    _card_meta_cache[arena_id] = result
    return result


def prompt_interactive_pick(
    pack_idx: int,
    pick_idx: int,
    current_pack: list[int],
    count: int = 1,
) -> list[int] | None:
    """Present a pack's cards and prompt the user to choose `count` by number.

    Returns the chosen arena_ids in input order, or None if the user aborts
    (Ctrl+C / EOF).
    """
    print(f"\nPack {pack_idx + 1} (pick {pick_idx + 1}):")
    for i, cid in enumerate(current_pack, 1):
        c = get_card_meta(cid)
        print(f"  {i}. [{cid}] {c['name']} — {c['type_line']} — CMC {c['cmc']} — {c['colors']}")
    size = len(current_pack)
    if count == 1:
        while True:
            try:
                choice = input("Pick card # (1-N): ").strip()
            except (KeyboardInterrupt, EOFError):
                print("\nStopped.")
                return None
            if choice.isdigit() and 1 <= int(choice) <= size:
                return [current_pack[int(choice) - 1]]
            print(f"  Invalid choice. Enter a number between 1 and {size}.")
    prompt = f"Pick {count} card #s (1-{size}, space/comma separated): "
    if size < count:
        print(f"  Pack has {size} cards; cannot pick {count}.")
        return None
    while True:
        try:
            raw = input(prompt).strip()
        except (KeyboardInterrupt, EOFError):
            print("\nStopped.")
            return None
        tokens = raw.replace(",", " ").split()
        if len(tokens) != count:
            print(f"  Enter exactly {count} numbers between 1 and {size}.")
            continue
        try:
            indices = [int(token) for token in tokens]
        except ValueError:
            print(f"  Numbers only, between 1 and {size}.")
            continue
        if any(index < 1 or index > size for index in indices):
            print(f"  Numbers must be between 1 and {size}.")
            continue
        if len(set(indices)) != count:
            print("  Pick distinct cards; no duplicates.")
            continue
        selected = [current_pack[index - 1] for index in indices]
        if len(set(selected)) != count:
            print("  Pick distinct cards; no duplicates.")
            continue
        return selected


MYTHIC_RATE = 1 / 8

RARITY_RANK = {"mythic": 4, "rare": 3, "uncommon": 2, "common": 1}


class DraftAborted(Exception):
    """Raised by a pick function when the player aborts the draft."""


@dataclass(frozen=True)
class PickRecord:
    """One pick by our seat: round_num is 1-based, pick_num 0-based."""

    round_num: int
    pick_num: int
    pack_index: int
    offered: tuple[int, ...]
    picked: tuple[int, ...]


@dataclass
class DraftResult:
    packs_by_round: list[list[list[int]]]
    picks: list[PickRecord] = field(default_factory=list)
    pool: list[int] = field(default_factory=list)
    aborted: bool = False


def _rarity_rank(arena_id: int, rarity_of: dict[int, str]) -> int:
    return RARITY_RANK.get(rarity_of.get(arena_id, "").lower(), 0)


def rarest_cards(
    cards: Sequence[int], rarity_of: dict[int, str], count: int = 1
) -> list[int]:
    """Return the `count` highest-rarity cards, unknown rarity ranking lowest.

    Ties break on the lowest arena_id so a given --seed reproduces every bot pick.
    """
    return sorted(cards, key=lambda aid: (-_rarity_rank(aid, rarity_of), aid))[:count]


def _draw(pool: list[int], count: int, rarity: str) -> list[int]:
    if count <= 0:
        return []
    if len(pool) < count:
        print(
            f"Warning: {rarity} pool too small ({len(pool)} cards, need {count})",
            file=sys.stderr,
        )
    picked = random.sample(pool, min(count, len(pool)))
    while len(picked) < count and pool:
        picked.append(random.choice(pool))
    return picked


def build_round_packs(
    by_rarity: dict[str, list[int]], seats: int, pack_size: int
) -> list[list[int]]:
    """Deal one pack per seat: a rare-or-mythic slot, 3 uncommons, commons after."""
    pools = {rarity: sorted(ids) for rarity, ids in by_rarity.items()}
    uncommon_count = min(3, max(pack_size - 1, 0))
    common_count = max(pack_size - 1 - uncommon_count, 0)

    packs: list[list[int]] = []
    for _ in range(seats):
        rare_pool = (
            pools["mythic"]
            if pools["mythic"] and random.random() < MYTHIC_RATE
            else pools["rare"]
        )
        if not rare_pool:
            rare_pool = next((ids for ids in pools.values() if ids), [])
        pack = _draw(rare_pool, 1, "rare-or-mythic")
        pack.extend(_draw(pools["uncommon"], uncommon_count, "uncommon"))
        pack.extend(_draw(pools["common"], common_count, "common"))
        random.shuffle(pack)
        packs.append(pack)
    return packs


def simulate_draft(
    by_rarity: dict[str, list[int]],
    seats: int,
    pack_size: int,
    pick_fn: Callable[[int, int, Sequence[int], dict[int, str]], Sequence[int]],
    *,
    cards_per_pick: int = 1,
) -> DraftResult:
    """Run a three-round pod draft without writing anything.

    pick_fn(round_num, pick_num, offered, rarity_of) returns the card ids our seat
    takes; bots always take the rarest card in the pack they hold.
    """
    rarity_of = {aid: rarity for rarity, ids in by_rarity.items() for aid in ids}
    picks_per_round = max(pack_size // cards_per_pick, 1)
    result = DraftResult(packs_by_round=[])
    try:
        for round_num in range(1, ROUNDS + 1):
            packs = build_round_packs(by_rarity, seats, pack_size)
            result.packs_by_round.append(packs)
            direction = 1 if round_num % 2 else -1
            for pick_num in range(picks_per_round):
                pack_index = (-pick_num * direction) % seats
                pack = packs[pack_index]
                offered = tuple(pack)
                picked = tuple(pick_fn(round_num, pick_num, offered, rarity_of))
                for arena_id in picked:
                    pack.remove(arena_id)
                result.picks.append(
                    PickRecord(round_num, pick_num, pack_index, offered, picked)
                )
                result.pool.extend(picked)
                for seat in range(1, seats):
                    bot_pack = packs[(seat - pick_num * direction) % seats]
                    for arena_id in rarest_cards(bot_pack, rarity_of, cards_per_pick):
                        bot_pack.remove(arena_id)
    except DraftAborted:
        result.aborted = True
    return result


def write(line: str):
    with open(LOG_PATH, "a", encoding="utf-8") as f:
        f.write(line + "\n")


# ---------------------------------------------------------------------------
# Quick Draft emit functions (Shape C + BotDraft pick)
# ---------------------------------------------------------------------------

def emit_pack(pack_cards: list[int], pack_num: int, pick_num: int, event_name: str):
    """Emit a BotDraft pack line matching real MTGA Quick Draft format (Shape C).

    PackNumber and PickNumber are 0-indexed, matching real logs.
    """
    payload = json.dumps({
        "Result": "Success",
        "EventName": event_name,
        "DraftStatus": "PickNext",
        "PackNumber": pack_num,
        "PickNumber": pick_num,
        "NumCardsToPick": 1,
        "DraftPack": [str(c) for c in pack_cards],
        "PackStyles": [],
        "PickedCards": [],
        "PickedStyles": [],
    })
    outer = json.dumps({"CurrentModule": "BotDraft", "Payload": payload})
    write(outer)
    print(f"  pack {pack_num + 1} pick {pick_num + 1} → {len(pack_cards)} cards offered")


def emit_pick(arena_id: int):
    """Emit a BotDraft pick line matching real MTGA Quick Draft format."""
    payload = json.dumps({"PickInfo": {"CardId": arena_id}})
    outer = json.dumps({"Payload": payload})
    write(f"[UnityCrossThreadLogger]==> BotDraft_DraftPick {outer}")


# ---------------------------------------------------------------------------
# Premier / Traditional / Autopick emit functions
# ---------------------------------------------------------------------------

def emit_premier_start(event_name: str):
    """Emit Event_Join start line for Premier/Traditional Draft."""
    payload_inner = json.dumps({"EventName": event_name})
    payload_outer = json.dumps({"Payload": payload_inner})
    outer = json.dumps({"request": payload_outer})
    write(f"[UnityCrossThreadLogger]==> Event_Join {outer}")


def emit_shape_a(pack_cards: list[int], pack_num: int, pick_num: int):
    """Emit a Shape A P1P1 CardsInPack line for Premier/Traditional Draft."""
    data = json.dumps({
        "CardsInPack": pack_cards,
        "PackNumber": pack_num,
        "PickNumber": pick_num,
    })
    write(data)
    print(f"  pack {pack_num + 1} pick {pick_num + 1} → {len(pack_cards)} cards offered (Shape A)")


def emit_shape_b(pack_cards: list[int], pack_num: int, pick_num: int):
    """Emit a Shape B Draft.Notify line for Premier/Traditional Draft (post-P1P1)."""
    data = json.dumps({
        "PackCards": ",".join(str(c) for c in pack_cards),
        "SelfPack": pack_num + 1,
        "SelfPick": pick_num + 1,
    })
    write(f"[UnityCrossThreadLogger]Draft.Notify {data}")
    print(f"  pack {pack_num + 1} pick {pick_num + 1} → {len(pack_cards)} cards offered (Shape B)")


def emit_pick_v2(arena_id: int):
    """Emit a Draft.MakeHumanDraftPick line for Premier Draft (V2)."""
    data = json.dumps({"cardId": arena_id})
    write(f"[UnityCrossThreadLogger]==> Draft.MakeHumanDraftPick {data}")


def emit_pick_v1(arena_id: int):
    """Emit an Event_PlayerDraftMakePick line for Traditional Draft (V1)."""
    payload = json.dumps({"GrpId": arena_id})
    request = json.dumps({"Payload": payload})
    outer = json.dumps({"request": request})
    write(f"[UnityCrossThreadLogger]==> Event_PlayerDraftMakePick {outer}")


def emit_shape_d(pack_cards: list[int], picked_id: int, event_name: str, pack_num: int, pick_num: int):
    """Emit a Shape D LogBusinessEvents combined pack+pick line (auto-pick)."""
    data = json.dumps({
        "EventId": event_name,
        "PackNumber": pack_num,
        "PickNumber": pick_num,
        "CardsInPack": pack_cards,
        "PickGrpId": picked_id,
        "AutoPick": True,
        "TimeRemainingOnPick": 0,
    })
    write(f"[UnityCrossThreadLogger]<==LogBusinessEvents {data}")
    print(f"  auto-pick P{pack_num + 1}P{pick_num + 1} — picked {picked_id} (Shape D)")


# ---------------------------------------------------------------------------
# Pick Two Draft emit functions
# ---------------------------------------------------------------------------

def emit_picktwo_start(event_name: str):
    """Emit EventJoin start line for Pick Two Draft."""
    request = json.dumps({"EventName": event_name, "EntryCurrencyType": "Gold", "EntryCurrencyPaid": 6000})
    outer = json.dumps({"request": request})
    write(f"[UnityCrossThreadLogger]==> EventJoin {outer}")


def emit_picktwo_picks(ids: list[int], pack: int, pick: int):
    """Emit EventPlayerDraftMakePick with GrpIds array for Pick Two (two cards per pick)."""
    request = json.dumps({"DraftId": "mock-draft-id", "GrpIds": ids, "Pack": pack, "Pick": pick})
    outer = json.dumps({"request": request})
    write(f"[UnityCrossThreadLogger]==> EventPlayerDraftMakePick {outer}")


def emit_picktwo_complete(event_name: str):
    """Emit DraftCompleteDraft completion line for Pick Two Draft."""
    request = json.dumps({"EventName": event_name, "IsBotDraft": False})
    outer = json.dumps({"request": request})
    write(f"[UnityCrossThreadLogger]==> DraftCompleteDraft {outer}")


# ---------------------------------------------------------------------------
# Log verification (re-parse the written log with the real scanner)
# ---------------------------------------------------------------------------

def _pack_offers_from_line(line: str) -> list[list[int]]:
    """Return the card-id list offered by one log line, for duplicate detection."""
    try:
        if "DraftPack" in line and "DraftStatus" in line:
            outer = json.loads(line[line.index("{"):])
            payload = outer.get("Payload")
            data = json.loads(payload) if isinstance(payload, str) else outer
            if data.get("DraftStatus") == "PickNext":
                return [[int(x) for x in data.get("DraftPack", [])]]
        elif "Draft.Notify" in line:
            idx = line.index("Draft.Notify ")
            data = json.loads(line[idx + len("Draft.Notify "):])
            return [[int(x) for x in data["PackCards"].split(",") if x.strip()]]
        elif "CardsInPack" in line:
            data = json.loads(line[line.index("{"):])
            return [[int(x) for x in data.get("CardsInPack", [])]]
    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
        return []
    return []


def _expected_last_offer(fmt: str, last: PickRecord) -> tuple[int, int]:
    return (last.round_num - 1, last.pick_num)


def _verify_log(
    log_path: Path,
    sim: DraftResult,
    seats: int,
    pack_size: int,
    cards_per_pick: int,
    fmt: str,
) -> bool:
    """Re-parse the written log through the real scanner and assert draft state."""
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from src.draft.log_scanner import _process_line
    from src.draft.state import DraftState

    state = DraftState()
    log_offers: list[list[int]] = []
    with open(log_path, encoding="utf-8", errors="replace") as f:
        for line in f:
            _process_line(line, state)
            log_offers.extend(_pack_offers_from_line(line))

    picks_per_round = max(pack_size // cards_per_pick, 1)
    expected_taken = ROUNDS * pack_size
    expected_last = _expected_last_offer(fmt, sim.picks[-1]) if sim.picks else (0, 0)
    expected_sizes = list(range(pack_size, 0, -cards_per_pick))

    size_problems: list[str] = []
    distinct_counts: list[int] = []
    for round_num in range(1, ROUNDS + 1):
        round_picks = [p for p in sim.picks if p.round_num == round_num]
        sizes = [len(p.offered) for p in round_picks]
        if sizes != expected_sizes:
            size_problems.append(f"round {round_num}: {sizes}")
        distinct_counts.append(len({p.pack_index for p in round_picks}))
    expected_distinct = min(seats, picks_per_round)

    taken_set = set(state.taken_cards)
    pool_ids = [c.get("arena_id") for c in state.taken_pool]
    offered_packs = [list(p.offered) for p in sim.picks] + log_offers
    dup_packs = sum(1 for pack in offered_packs if len(pack) != len(set(pack)))

    checks: list[tuple[str, bool, str]] = [
        (
            "taken_cards count",
            len(state.taken_cards) == expected_taken,
            f"expected {expected_taken} ({ROUNDS} × {pack_size}), got {len(state.taken_cards)}",
        ),
        (
            "player pool matches taken_cards in order",
            state.taken_cards == sim.pool,
            f"{len(sim.pool)} picks tracked",
        ),
        (
            "offers descend per round",
            not size_problems,
            "ok" if not size_problems else "; ".join(size_problems),
        ),
        (
            "log offers match simulated offers",
            log_offers == [list(p.offered) for p in sim.picks],
            f"{len(log_offers)} offers parsed",
        ),
        (
            "distinct packs per round",
            all(count == expected_distinct for count in distinct_counts),
            f"expected {expected_distinct}, got {distinct_counts}",
        ),
        (
            "packs dealt per round",
            len(sim.packs_by_round) == ROUNDS
            and all(len(packs) == seats for packs in sim.packs_by_round),
            f"{[len(packs) for packs in sim.packs_by_round]} packs",
        ),
        (
            "last pack/pick",
            (state.pack_num, state.pick_num) == expected_last,
            f"expected {expected_last}, got {(state.pack_num, state.pick_num)}",
        ),
        (
            "pack_cards empty at end",
            not state.pack_cards,
            f"{len(state.pack_cards)} cards left",
        ),
        (
            "taken_pool subset of taken_cards",
            all(aid in taken_set for aid in pool_ids),
            f"{len(pool_ids)} pool entries",
        ),
        (
            "no duplicate arena_id within a pack",
            dup_packs == 0,
            f"{dup_packs} pack(s) with duplicates",
        ),
    ]

    ok = True
    for name, passed, detail in checks:
        print(f"  [{'PASS' if passed else 'FAIL'}] {name} — {detail}")
        ok = ok and passed
    return ok


# ---------------------------------------------------------------------------
# Main dispatcher
# ---------------------------------------------------------------------------

_EVENT_PREFIXES = {
    "quick": "QuickDraftEmblem",
    "premier": "Draft",
    "traditional": "Trad_Draft",
    "autopick": "Draft",
    "picktwo": "PickTwoDraft",
}

# 17Lands event types; the advisor cache is keyed by these names, not CLI shorthands.
_ADVISOR_FORMATS = {
    "quick": "QuickDraft",
    "premier": "PremierDraft",
    "traditional": "TradDraft",
    "autopick": "PremierDraft",
    "picktwo": "PickTwoDraft",
}


def _event_name(fmt: str, set_code: str) -> str:
    today = date.today().strftime("%Y%m%d")
    return f"{_EVENT_PREFIXES[fmt]}_{set_code.upper()}_{today}"


def _emit_start(fmt: str, event_name: str) -> None:
    if fmt == "quick":
        payload = json.dumps({"EventName": event_name, "DraftStatus": "Idle"})
        request = json.dumps({"Payload": payload})
        write(f"[UnityCrossThreadLogger]==> BotDraft_DraftStatus {json.dumps({'request': request})}")
    elif fmt == "picktwo":
        emit_picktwo_start(event_name)
    else:
        emit_premier_start(event_name)


def _emit_offer(
    fmt: str, offered: list[int], round_num: int, pick_num: int, event_name: str
) -> None:
    if fmt == "quick":
        emit_pack(offered, pack_num=round_num - 1, pick_num=pick_num, event_name=event_name)
    elif fmt in ("premier", "traditional") and round_num == 1 and pick_num == 0:
        emit_shape_a(offered, pack_num=round_num - 1, pick_num=pick_num)
    else:
        emit_shape_b(offered, pack_num=round_num - 1, pick_num=pick_num)


def _emit_pick(fmt: str, picked: list[int], round_num: int, pick_num: int) -> None:
    if fmt == "quick":
        for arena_id in picked:
            emit_pick(arena_id)
    elif fmt == "premier":
        emit_pick_v2(picked[0])
    elif fmt == "traditional":
        emit_pick_v1(picked[0])
    elif fmt == "picktwo":
        emit_picktwo_picks(picked, pack=round_num - 1, pick=pick_num)


def _card_color_names(meta: dict) -> list[str]:
    try:
        colors = json.loads(meta.get("colors") or "[]")
    except json.JSONDecodeError:
        return []
    return [color for color in colors if isinstance(color, str)]


def print_pool_summary(pool: list[int]) -> None:
    rarity_counts: dict[str, int] = {}
    color_counts: dict[str, int] = {}
    for arena_id in pool:
        meta = get_card_meta(arena_id)
        rarity = (meta.get("rarity") or "unknown").lower()
        rarity_counts[rarity] = rarity_counts.get(rarity, 0) + 1
        for color in _card_color_names(meta) or ["colorless"]:
            color_counts[color] = color_counts.get(color, 0) + 1

    rarity_order = sorted(rarity_counts, key=lambda r: (-RARITY_RANK.get(r, 0), r))
    print(f"\nDraft pool: {len(pool)} cards")
    print("  by rarity: " + ", ".join(f"{r} {rarity_counts[r]}" for r in rarity_order))
    print(
        "  by color:  "
        + ", ".join(f"{c} {color_counts[c]}" for c in sorted(color_counts))
    )
    print("  picks:")
    for index, arena_id in enumerate(pool, 1):
        meta = get_card_meta(arena_id)
        colors = ", ".join(_card_color_names(meta)) or "C"
        print(f"    {index:2d}. {meta['name']} ({meta['rarity'] or '?'} — {colors})")


def main(argv: list[str] | None = None) -> None:
    ns = parse_args(argv)
    if ns.seed is not None:
        random.seed(ns.seed)
    set_code = ns.set_code.lower()
    fmt = ns.fmt
    by_rarity = get_cards_by_rarity(set_code)
    total = sum(len(ids) for ids in by_rarity.values())
    print(f"Loaded {total} {set_code.upper()} cards from DB")
    for rarity, ids in by_rarity.items():
        print(f"  {rarity}: {len(ids)}")

    event_name = _event_name(fmt, set_code)
    cards_per_pick = 2 if fmt == "picktwo" else 1
    picks_per_round = max(ns.pack_size // cards_per_pick, 1)

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOG_PATH.write_text("", encoding="utf-8")
    print(f"Log file: {LOG_PATH.resolve()}")
    print(
        f"Event:    {event_name}  format={fmt}  seats={ns.seats}  pack_size={ns.pack_size}"
    )
    print()

    if not ns.auto:
        try:
            input("Press Enter to start the draft...")
        except (KeyboardInterrupt, EOFError):
            print("\nStopped.")
            return

    _emit_start(fmt, event_name)

    print(f"\n{ROUNDS * picks_per_round} picks total. ", end="")
    if ns.interactive:
        print("Choose each card manually (Ctrl+C to quit).")
    elif ns.auto:
        print("Auto mode — running all picks...")
    else:
        print("Press Enter for each pick (Ctrl+C to quit).")
    print()

    def wait_for_enter() -> None:
        try:
            input()
        except (KeyboardInterrupt, EOFError):
            raise DraftAborted

    def player_pick(
        round_num: int,
        pick_num: int,
        offered: Sequence[int],
        rarity_of: dict[int, str],
    ) -> list[int]:
        offered_list = list(offered)
        manual_pacing = not ns.auto and not ns.interactive
        if fmt == "autopick":
            if manual_pacing:
                wait_for_enter()
            picked = rarest_cards(offered_list, rarity_of, cards_per_pick)
            emit_shape_d(offered_list, picked[0], event_name, round_num - 1, pick_num)
            print(f"  P{round_num} P{pick_num + 1}: picked {picked[0]}")
            return picked

        _emit_offer(fmt, offered_list, round_num, pick_num, event_name)
        if manual_pacing:
            wait_for_enter()
        if ns.interactive:
            chosen = prompt_interactive_pick(
                round_num - 1, pick_num, offered_list, count=cards_per_pick
            )
            if chosen is None:
                raise DraftAborted
            picked = chosen
        else:
            picked = rarest_cards(offered_list, rarity_of, cards_per_pick)
        _emit_pick(fmt, picked, round_num, pick_num)
        print(f"  P{round_num} P{pick_num + 1}: picked {', '.join(str(c) for c in picked)}")
        return picked

    sim = simulate_draft(
        by_rarity, ns.seats, ns.pack_size, player_pick, cards_per_pick=cards_per_pick
    )
    if sim.aborted:
        print("\nStopped.")
        return

    # Real logs close with DraftCompleteDraft; it also clears pack_cards for the
    # autopick format, whose Shape D lines leave the last pack in scanner state.
    emit_picktwo_complete(event_name)
    print_pool_summary(sim.pool)

    if ns.verify:
        print("\nVerifying written log with the real scanner...")
        if not _verify_log(LOG_PATH, sim, ns.seats, ns.pack_size, cards_per_pick, fmt):
            print("VERIFY FAILED")
            sys.exit(1)
        print("VERIFY PASSED")

    if ns.verify_advisor:
        smoke_script = SCRIPT_DIR / "advisor_smoke.py"
        if not smoke_script.exists():
            print(
                f"ERROR: {smoke_script} not found — cannot verify advisor",
                file=sys.stderr,
            )
            sys.exit(2)
        print("\nVerifying advisor via advisor_smoke.py...")
        proc = subprocess.run(
            [
                sys.executable,
                str(smoke_script),
                "--set",
                set_code,
                "--format",
                _ADVISOR_FORMATS[fmt],
            ],
            check=False,
        )
        if proc.returncode != 0:
            print(f"ADVISOR VERIFY FAILED (exit {proc.returncode})")
            sys.exit(proc.returncode)
        print("ADVISOR VERIFY PASSED")

    print("Draft complete.")


if __name__ == "__main__":
    main()
