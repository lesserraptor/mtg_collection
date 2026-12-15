"""log_scanner.py — Watchdog + asyncio bridge for MTGA draft log parsing.

Architecture mirrors src/watcher.py exactly:
  - LogScanner (FileSystemEventHandler) runs in watchdog OS thread.
  - on_modified() only calls loop.call_soon_threadsafe(queue.put_nowait, path).
  - log_consumer() is an asyncio coroutine: dequeues events, reads new bytes,
    calls _process_line() on each new line, updates DraftState, pushes SSE events.
  - DraftState mutation only ever happens on the asyncio thread — safe, no
    cross-thread state access.
"""

import asyncio
import json
import logging
import threading
from pathlib import Path

from watchdog.events import FileSystemEventHandler
from watchdog.observers.polling import PollingObserver as Observer

from src.db.schema import DB_PATH
from src.draft.seventeen_lands import get_ratings
from src.draft.state import DraftPhase, DraftState

from src.draft.seventeenlands_cache import SeventeenLandsCache, MtgDraftMetrics, normalize_colors
from src.draft.advisor_adapter import DraftAdvisorAdapter
from src.draft import scryfall_tags

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Metric definitions — importable by routes and templates
# ---------------------------------------------------------------------------
METRICS = {
    'gihwr': {'field': 'ever_drawn_win_rate',       'label': 'GIHWR', 'pct': True,  'higher_better': True},
    'ohwr':  {'field': 'opening_hand_win_rate',      'label': 'OHWR',  'pct': True,  'higher_better': True},
    'iwd':   {'field': 'drawn_improvement_win_rate', 'label': 'IWD',   'pct': True,  'higher_better': True},
    'gwr':   {'field': 'win_rate',                   'label': 'GWR',   'pct': True,  'higher_better': True},
    'ata':   {'field': 'avg_pick',                   'label': 'ATA',   'pct': False, 'higher_better': False},
    'alsa':  {'field': 'avg_seen',                   'label': 'ALSA',  'pct': False, 'higher_better': False},
}
DEFAULT_METRIC_ORDER = ['gihwr', 'ohwr', 'iwd', 'gwr', 'ata', 'alsa']

# ---------------------------------------------------------------------------
# MTG Draft advisor singletons (lazily initialized by compute_advisor_recs)
# ---------------------------------------------------------------------------
_advisor_cache = None
_advisor_adapter = None
_advisor_key = None

_CARD_SELECT = (
    "SELECT arena_id, name, colors, type_line, mana_cost, cmc, oracle_text, "
    "set_code, rarity, image_uri_front FROM cards WHERE arena_id=?"
)

# ---------------------------------------------------------------------------
# Draft start event prefixes
# ---------------------------------------------------------------------------
DRAFT_START_PREFIXES = [
    "[UnityCrossThreadLogger]==> Event_Join ",
    "[UnityCrossThreadLogger]==> EventJoin ",
    "[UnityCrossThreadLogger]==> BotDraft_DraftStatus ",
    "[UnityCrossThreadLogger]==> BotDraftDraftStatus ",
]

# ---------------------------------------------------------------------------
# Pack event prefixes
# ---------------------------------------------------------------------------
PACK_NOTIFY_PREFIX = "[UnityCrossThreadLogger]Draft.Notify "

# ---------------------------------------------------------------------------
# Pick event prefixes
# ---------------------------------------------------------------------------
PICK_PREFIX_V1 = "[UnityCrossThreadLogger]==> Event_PlayerDraftMakePick "
PICK_PREFIX_V1B = "[UnityCrossThreadLogger]==> EventPlayerDraftMakePick "
PICK_PREFIX_V2 = "[UnityCrossThreadLogger]==> Draft.MakeHumanDraftPick "
PICK_PREFIX_BOT = "[UnityCrossThreadLogger]==> BotDraft_DraftPick "
PICK_PREFIX_BOT_B = "[UnityCrossThreadLogger]==> BotDraftDraftPick "

# Known Alchemy/digital set code prefixes to strip before querying 17lands
_ALCHEMY_PREFIXES = ("Y25", "Y", "A")

# Draft type → format string mapping
_DRAFT_FORMAT_MAP = {
    "Trad": "TradDraft",
    "TradDraft": "TradDraft",
    "PremierDraft": "PremierDraft",
    "Draft": "PremierDraft",
    "BotDraft": "QuickDraft",
    "QuickDraft": "QuickDraft",
    "PickTwoDraft": "PickTwoDraft",
    "Sealed": "Sealed",
    "TradSealed": "TradSealed",
}

# Default entry costs per format (gold) — used when entry cost not captured from draft start
_DEFAULT_COST = {
    "QuickDraft": 5000,
    "PremierDraft": 10000,
    "PickTwoDraft": 6000,
    "TradDraft": 10000,
}


def _strip_alchemy_prefix(code: str) -> str:
    """Remove known Alchemy prefixes (Y25, Y, A) from set code."""
    for prefix in _ALCHEMY_PREFIXES:
        if code.startswith(prefix) and len(code) > len(prefix):
            stripped = code[len(prefix):]
            # Only strip if result looks like a real set code (2–4 alpha chars)
            if stripped.isalpha() and 2 <= len(stripped) <= 4:
                return stripped.upper()
    return code.upper()


def _derive_set_and_format(event_name: str, *, bot_draft: bool = False) -> tuple[str, str]:
    """Derive (set_code, format) from an Arena EventName like 'QuickDraft_FRA_20261027'."""
    parts = event_name.split("_")
    set_code_raw = next(
        (p for i, p in enumerate(parts) if i > 0 and p.isalpha() and 2 <= len(p) <= 5),
        parts[2] if len(parts) >= 3 else "",
    )
    set_code = _strip_alchemy_prefix(set_code_raw) if set_code_raw else ""
    draft_type = parts[0] if parts else ""
    if draft_type == "Trad" and len(parts) >= 2 and parts[1] == "Draft":
        fmt = "TradDraft"
    elif bot_draft or draft_type in ("BotDraft", "QuickDraft", "QuickDraftEmblem") or "BotDraft" in parts:
        fmt = "QuickDraft"
    elif "PickTwoDraft" in parts:
        fmt = "PickTwoDraft"
    else:
        fmt = _DRAFT_FORMAT_MAP.get(draft_type, "PremierDraft")
    return set_code, fmt


def _is_draft_event(event_name: str) -> bool:
    """True when an EventName denotes a limited (draft/sealed) event."""
    parts = event_name.split("_")
    draft_type = parts[0] if parts else ""
    if draft_type in _DRAFT_FORMAT_MAP:
        return True
    if "Draft" in event_name or "Sealed" in event_name:
        return True
    return any(
        i > 0 and p.isalpha() and p.isupper() and 2 <= len(p) <= 5
        for i, p in enumerate(parts)
    )


# Match event prefix for tracking wins
MATCH_STATE_PREFIX = "[UnityCrossThreadLogger]==> matchGameRoomStateChangedEvent "


def _publish_draft_detected(
    app, prev_set: str, prev_fmt: str, set_code: str, fmt: str
) -> None:
    """Signal a newly detected (set, format) and drop overrides it contradicts."""
    fmt_override = getattr(app.state, "draft_format_override", None)
    set_override = getattr(app.state, "draft_set_override", None)
    pair_changed = prev_set != set_code or prev_fmt != fmt
    override_stale = bool(
        (fmt_override and fmt_override != fmt)
        or (set_override and set_override.upper() != set_code.upper())
    )
    if not pair_changed and not override_stale:
        return
    if fmt_override and fmt_override != fmt:
        app.state.draft_format_override = None
    if set_override and set_override.upper() != set_code.upper():
        app.state.draft_set_override = None
    queue = getattr(app.state, "draft_sidebar_queue", None)
    if queue is not None:
        queue.put_nowait(None)


def _process_line(line: str, state: DraftState, app=None) -> bool:
    """Parse a single log line and update state in-place.

    Returns True if state changed (i.e., a draft event was detected).
    All JSON parsing is wrapped in try/except — never raises.
    """
    changed = False

    # ------------------------------------------------------------------
    # Draft start detection
    # ------------------------------------------------------------------
    for prefix in DRAFT_START_PREFIXES:
        idx = line.find(prefix)
        if idx != -1:
            try:
                outer = json.loads(line[idx + len(prefix):])
                request_str = outer.get("request") or outer.get("Request", "{}")
                request = json.loads(request_str)
                payload = request.get("Payload", "")
                payload_obj = {}
                if payload:
                    payload_obj = json.loads(payload) if isinstance(payload, str) else payload
                event_name = request.get("EventName") or payload_obj.get("EventName", "")
                if not event_name or not _is_draft_event(event_name):
                    logger.debug("log_scanner: ignoring non-draft event join")
                    return changed
                set_code, fmt = _derive_set_and_format(event_name, bot_draft="BotDraft" in prefix)
                prev_set, prev_fmt = state.set_code, state.format
                state.set_code = set_code
                state.format = fmt
                state.phase = DraftPhase.DRAFT_STARTED
                state.pack_cards = []
                state.taken_cards = []
                state.taken_pool = []
                state.picks_recorded = 0
                state.ratings = {}
                state.pack_num = 0
                state.pick_num = 0
                state.entry_cost_gold = 0
                state.wins = 0
                # Reset advisor cache/adapter so a fresh one is created for the new draft
                global _advisor_cache, _advisor_adapter, _advisor_key
                _advisor_cache = None
                _advisor_adapter = None
                _advisor_key = None
                entry_currency = payload_obj.get("EntryCurrencyPaid") or payload_obj.get("EntryCurrency")
                if entry_currency:
                    for curr in entry_currency if isinstance(entry_currency, list) else [entry_currency]:
                        if curr.get("CurrencyType") == "Gold":
                            state.entry_cost_gold = int(curr.get("Quantity", 0))
                            break
                if not entry_currency:
                    request_entry = request.get("EntryCurrencyPaid") or request.get("EntryCurrency")
                    if request_entry is not None:
                        if isinstance(request_entry, (int, float)):
                            state.entry_cost_gold = int(request_entry)
                        elif isinstance(request_entry, list):
                            for curr in request_entry:
                                if curr.get("CurrencyType") == "Gold":
                                    state.entry_cost_gold = int(curr.get("Quantity", 0))
                                    break
                changed = True
                if app is not None:
                    _publish_draft_detected(app, prev_set, prev_fmt, set_code, fmt)
                logger.debug(
                    "log_scanner: draft started — set=%s format=%s",
                    state.set_code,
                    state.format,
                )
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                logger.debug("log_scanner: failed to parse draft start line", exc_info=False)
            break  # Only one prefix can match per line

    if changed:
        return changed

    # ------------------------------------------------------------------
    # Pack detection — Shape B (Draft.Notify, post-P1P1)
    # Must be checked before Shape A to avoid double-matching on some lines
    # ------------------------------------------------------------------
    idx = line.find(PACK_NOTIFY_PREFIX)
    if idx != -1:
        try:
            data = json.loads(line[idx + len(PACK_NOTIFY_PREFIX):])
            card_ids = [int(x) for x in data["PackCards"].split(",") if x.strip()]
            state.pack_cards = card_ids
            if "SelfPack" in data:
                state.pack_num = max(int(data["SelfPack"]) - 1, 0)
            if "SelfPick" in data:
                state.pick_num = max(int(data["SelfPick"]) - 1, 0)
            state.phase = DraftPhase.PACK_OFFERED
            changed = True
            logger.debug(
                "log_scanner: pack offered (Draft.Notify) — %d cards, P%dP%d",
                len(card_ids),
                state.pack_num + 1,
                state.pick_num + 1,
            )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse Draft.Notify line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Pack detection — Shape A (P1P1 CardsInPack)
    # ------------------------------------------------------------------
    if "CardsInPack" in line and "BotDraft_DraftStatus" not in line and "LogBusinessEvents" not in line:
        try:
            json_start = line.index("{")
            data = json.loads(line[json_start:])
            card_ids = [int(x) for x in data.get("CardsInPack", [])]
            if card_ids:
                state.pack_cards = card_ids
                state.pack_num = data.get("PackNumber", 1)
                state.pick_num = data.get("PickNumber", 1)
                state.phase = DraftPhase.PACK_OFFERED
                changed = True
                logger.debug(
                    "log_scanner: pack offered (CardsInPack) — %d cards",
                    len(card_ids),
                )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse CardsInPack line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Pack detection — Shape C (Quick Draft DraftPack)
    # ------------------------------------------------------------------
    if 'DraftPack' in line and 'DraftStatus' in line:
        try:
            json_start = line.index("{")
            outer = json.loads(line[json_start:])
            # Real Quick Draft lines: {"CurrentModule":"BotDraft","Payload":"{...}"}
            # Payload is a nested JSON string containing DraftStatus/DraftPack/EventName
            payload_str = outer.get("Payload")
            if isinstance(payload_str, str):
                data = json.loads(payload_str)
            else:
                data = outer
            if data.get("DraftStatus") == "PickNext":
                card_ids = [int(x) for x in data.get("DraftPack", [])]
                if card_ids:
                    state.pack_cards = card_ids
                    state.pack_num = data.get("PackNumber", state.pack_num)
                    state.pick_num = data.get("PickNumber", state.pick_num)
                    state.phase = DraftPhase.PACK_OFFERED
                    changed = True
                    # Merge PickedCards — fixes stale taken_cards after app restart mid-draft
                    picked_ids = [int(x) for x in data.get("PickedCards", []) if str(x).strip()]
                    if len(picked_ids) > len(state.taken_cards):
                        state.taken_cards = picked_ids
                    # A DraftPack line can belong to a different draft than the one
                    # already in state (app restarted mid-draft); a matching name is a no-op.
                    event_name = data.get("EventName", "")
                    if event_name:
                        derived_set, derived_fmt = _derive_set_and_format(event_name)
                        if derived_set and derived_set != state.set_code:
                            state.set_code = derived_set
                            logger.debug(
                                "log_scanner: draft set re-derived via DraftPack — set=%s",
                                state.set_code,
                            )
                        if derived_fmt and derived_fmt != state.format:
                            state.format = derived_fmt
                            logger.debug(
                                "log_scanner: draft format re-derived via DraftPack — format=%s",
                                state.format,
                            )
                    logger.debug(
                        "log_scanner: pack offered (DraftPack) — %d cards",
                        len(card_ids),
                    )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse DraftPack line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Pick detection — Premier V1 / Traditional
    # ------------------------------------------------------------------
    idx = line.find(PICK_PREFIX_V1)
    if idx != -1:
        try:
            outer = json.loads(line[idx + len(PICK_PREFIX_V1):])
            request_str = outer.get("request", "{}")
            request = json.loads(request_str) if isinstance(request_str, str) else request_str
            payload_str = request.get("Payload", "{}")
            payload = json.loads(payload_str) if isinstance(payload_str, str) else payload_str
            arena_ids = payload.get("GrpIds")
            if arena_ids is None:
                grp_id = payload.get("GrpId")
                arena_ids = [int(grp_id)] if grp_id is not None else []
            else:
                arena_ids = [int(x) for x in arena_ids]
            for arena_id in arena_ids:
                state.taken_cards.append(arena_id)
            state.pack_cards = [cid for cid in state.pack_cards if cid not in arena_ids]
            state.phase = DraftPhase.PICK_MADE
            changed = True
            logger.debug("log_scanner: pick made (V1) — arena_ids=%s", arena_ids)
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse pick V1 line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Pick detection — Premier V1 (no underscore variant, Pick Two)
    # GrpIds may be at request level or inside Payload
    # ------------------------------------------------------------------
    idx = line.find(PICK_PREFIX_V1B)
    if idx != -1:
        try:
            outer = json.loads(line[idx + len(PICK_PREFIX_V1B):])
            request_str = outer.get("request", "{}")
            request = json.loads(request_str) if isinstance(request_str, str) else request_str
            payload_str = request.get("Payload", "{}")
            payload = json.loads(payload_str) if isinstance(payload_str, str) else payload_str
            arena_ids = request.get("GrpIds") or payload.get("GrpIds")
            if arena_ids is None:
                grp_id = request.get("GrpId") or payload.get("GrpId")
                arena_ids = [int(grp_id)] if grp_id is not None else []
            else:
                arena_ids = [int(x) for x in arena_ids]
            for arena_id in arena_ids:
                state.taken_cards.append(arena_id)
            state.pack_cards = [cid for cid in state.pack_cards if cid not in arena_ids]
            state.phase = DraftPhase.PICK_MADE
            changed = True
            logger.debug("log_scanner: pick made (V1B) — arena_ids=%s", arena_ids)
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse pick V1B line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Pick detection — Premier V2
    # ------------------------------------------------------------------
    idx = line.find(PICK_PREFIX_V2)
    if idx != -1:
        try:
            data = json.loads(line[idx + len(PICK_PREFIX_V2):])
            arena_id = int(data["cardId"])
            state.taken_cards.append(arena_id)
            state.pack_cards = [cid for cid in state.pack_cards if cid != arena_id]
            state.phase = DraftPhase.PICK_MADE
            changed = True
            logger.debug("log_scanner: pick made (V2) — arena_id=%d", arena_id)
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse pick V2 line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Pick detection — Quick Draft (BotDraft)
    # ------------------------------------------------------------------
    bot_prefix = next((p for p in (PICK_PREFIX_BOT_B, PICK_PREFIX_BOT) if p in line), None)
    if bot_prefix is not None:
        try:
            idx = line.index(bot_prefix)
            outer = json.loads(line[idx + len(bot_prefix):])
            request_str = outer.get("request")
            request = json.loads(request_str) if isinstance(request_str, str) else request_str
            if not isinstance(request, dict):
                request = {}
            payload_str = outer.get("Payload") or request.get("Payload") or "{}"
            payload = json.loads(payload_str) if isinstance(payload_str, str) else payload_str
            if not isinstance(payload, dict):
                payload = {}
            pick_info = request.get("PickInfo") or payload.get("PickInfo") or {}
            card_ids = pick_info.get("CardIds")
            if card_ids is None:
                card_id = pick_info.get("CardId")
                card_ids = [card_id] if card_id is not None else []
            arena_ids = [int(x) for x in card_ids]
            if arena_ids:
                state.taken_cards.extend(arena_ids)
                state.pack_cards = [cid for cid in state.pack_cards if cid not in arena_ids]
                state.phase = DraftPhase.PICK_MADE
                changed = True
                logger.debug("log_scanner: pick made (BotDraft) — arena_ids=%s", arena_ids)
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse BotDraft pick line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Pack+pick combined — Shape D (LogBusinessEvents auto-pick / timer-expired)
    # ------------------------------------------------------------------
    if "LogBusinessEvents" in line and "PickGrpId" in line:
        try:
            json_start = line.index("{")
            data = json.loads(line[json_start:])
            if "PickGrpId" in data and "CardsInPack" in data:
                card_ids = [int(x) for x in data.get("CardsInPack", [])]
                picked_id = int(data["PickGrpId"])
                if card_ids:
                    state.pack_cards = card_ids
                    state.pack_num = data.get("PackNumber", state.pack_num)
                    state.pick_num = data.get("PickNumber", state.pick_num)
                state.taken_cards.append(picked_id)
                state.phase = DraftPhase.PICK_MADE
                changed = True
                logger.debug(
                    "log_scanner: Shape D auto-pick — arena_id=%d P%sP%s",
                    picked_id, state.pack_num, state.pick_num,
                )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse Shape D (LogBusinessEvents) line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Draft complete
    # ------------------------------------------------------------------
    if "Draft_CompleteDraft" in line and "DraftId" in line:
        try:
            json_start = line.index("{")
            data = json.loads(line[json_start:])
            if "DraftId" in data:
                state.phase = DraftPhase.DRAFT_COMPLETE
                state.pack_cards = []
                changed = True
                logger.debug(
                    "log_scanner: draft complete — DraftId=%s", data.get("DraftId")
                )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse Draft_CompleteDraft line", exc_info=False)
        return changed

    idx = line.find("[UnityCrossThreadLogger]==> DraftCompleteDraft ")
    if idx != -1:
        try:
            outer = json.loads(line[idx + len("[UnityCrossThreadLogger]==> DraftCompleteDraft "):])
            request_str = outer.get("request", "{}")
            request = json.loads(request_str) if isinstance(request_str, str) else request_str
            event_name = request.get("EventName", "")
            if event_name:
                parts = event_name.split("_")
                draft_type = parts[0] if parts else ""
                set_code_raw = ""
                for i, part in enumerate(parts):
                    if part.isalpha() and 2 <= len(part) <= 5 and i > 0:
                        set_code_raw = part
                        break
                if not set_code_raw and len(parts) >= 3:
                    set_code_raw = parts[2]
                set_code = _strip_alchemy_prefix(set_code_raw) if set_code_raw else ""
                if "PickTwoDraft" in parts:
                    fmt = "PickTwoDraft"
                elif draft_type == "Trad" and len(parts) >= 2 and parts[1] == "Draft":
                    fmt = "TradDraft"
                elif draft_type == "BotDraft" or "BotDraft" in parts:
                    fmt = "QuickDraft"
                else:
                    fmt = _DRAFT_FORMAT_MAP.get(draft_type, "PremierDraft")
                if not state.set_code:
                    state.set_code = set_code
                if not state.format:
                    state.format = fmt
                state.phase = DraftPhase.DRAFT_COMPLETE
                state.pack_cards = []
                changed = True
                logger.debug(
                    "log_scanner: draft complete (fallback) — set=%s format=%s",
                    state.set_code,
                    state.format,
                )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logger.debug("log_scanner: failed to parse DraftCompleteDraft line", exc_info=False)
        return changed

    # ------------------------------------------------------------------
    # Match events — track wins during draft matches
    # ------------------------------------------------------------------
    idx = line.find(MATCH_STATE_PREFIX)
    if idx != -1:
        try:
            outer = json.loads(line[idx + len(MATCH_STATE_PREFIX):])
            request_str = outer.get("request", "{}")
            request = json.loads(request_str) if isinstance(request_str, str) else request_str
            payload_str = request.get("Payload", "{}")
            payload = json.loads(payload_str) if isinstance(payload_str, str) else payload_str
            game_state = payload.get("gameState", {})
            if game_state:
                winning_team = game_state.get("winningTeamId")
                if winning_team is not None and winning_team > 0:
                    state.wins += 1
                    changed = True
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            pass
        return changed

    return changed


def _card_dict_from_row(row) -> dict:
    return {
        "arena_id": row[0], "name": row[1], "colors": row[2] or "",
        "type_line": row[3] or "", "mana_cost": row[4] or "", "cmc": row[5],
        "oracle_text": row[6] or "", "set_code": row[7] or "", "rarity": row[8] or "",
        "image_uri_front": row[9] or "",
    }


class AdvisorRecommendations(dict):
    def __init__(self, mapping=None, lane="All Decks", lane_colors=None):
        super().__init__(mapping or {})
        self.lane = lane
        self.lane_colors = list(lane_colors or [])


def _advisor_cache_for(app):
    global _advisor_cache
    if _advisor_cache is None:
        db_path = getattr(app.state, "db_path", None) or str(DB_PATH)
        _advisor_cache = SeventeenLandsCache(db_path)
    return _advisor_cache


def _get_advisor(app, set_code: str, fmt: str) -> DraftAdvisorAdapter:
    global _advisor_adapter, _advisor_key
    key = (set_code, fmt)
    if _advisor_adapter is None or _advisor_key != key:
        _advisor_adapter = DraftAdvisorAdapter(
            _advisor_cache_for(app), set_code, fmt, {}
        )
        _advisor_key = key
    return _advisor_adapter


def warm_advisor_cache(app, set_code: str, fmt: str, taken_pool=None) -> None:
    """Fetch one set/format, plus the lane's colour pair, off the event loop."""
    if not set_code:
        return
    cache = _advisor_cache_for(app)
    cache.fetch_set_ratings(set_code, fmt)
    scryfall_tags.load_tags(set_code)
    lane, _ = _get_advisor(app, set_code, fmt).detect_lane(list(taken_pool or []))
    if lane and lane != "All Decks":
        cache.fetch_archetype_ratings(set_code, fmt, lane)


def sync_taken_pool(app, state) -> None:
    """Record picks made since the last sync and re-sync the advisor's pool."""
    pending = state.taken_cards[state.picks_recorded:]
    if not pending:
        return
    indexes = {card.get("arena_id"): i for i, card in enumerate(state.taken_pool)}
    for arena_id in pending:
        index = indexes.get(arena_id)
        if index is not None:
            card = state.taken_pool[index]
            state.taken_pool[index] = {**card, "count": card.get("count", 1) + 1}
            continue
        row = app.state.db.execute(_CARD_SELECT, (arena_id,)).fetchone()
        if row is None:
            continue
        state.taken_pool.append({**_card_dict_from_row(row), "count": 1})
        indexes[arena_id] = len(state.taken_pool) - 1
    state.picks_recorded = len(state.taken_cards)
    if getattr(app.state, "draft_advisor_mode", "simple") == "mtg_draft":
        _get_advisor(app, state.set_code, state.format).set_taken(state.taken_pool)


def compute_advisor_recs(app, state, pack_arena_ids, pick_num, pack_num, set_code, fmt):
    """Compute MTG Draft advisor recommendations for a pack.

    Returns a dict keyed by arena_id -> recommendation dict. Returns {} when
    advisor mode is not "mtg_draft" so existing render_pack_html behavior is
    unchanged when advisor_recs is None/empty.
    """
    advisor_mode = getattr(app.state, "draft_advisor_mode", "simple")
    arena_id_to_card = {}
    for cid in pack_arena_ids + list(getattr(state, "taken_cards", [])):
        row = app.state.db.execute(_CARD_SELECT, (cid,)).fetchone()
        if row:
            arena_id_to_card[cid] = _card_dict_from_row(row)
    sync_taken_pool(app, state)
    if advisor_mode != "mtg_draft":
        return AdvisorRecommendations()
    adapter = _get_advisor(app, set_code, fmt)
    adapter.arena_id_to_card = arena_id_to_card
    adapter.set_taken(state.taken_pool)
    # Engine expects 1-based pick/pack; state stores 0-based
    recs = adapter.evaluate_pack(list(pack_arena_ids), pick_num + 1, pack_num + 1)
    return AdvisorRecommendations(
        {r["arena_id"]: r for r in recs if "arena_id" in r},
        lane=getattr(adapter, "last_lane", "All Decks"),
        lane_colors=getattr(adapter, "last_lane_colors", []),
    )


# ---------------------------------------------------------------------------
# Server-side rendering helper
# ---------------------------------------------------------------------------

def _pool_rows(state, ratings: dict | None) -> list[dict]:
    rows = []
    for card in getattr(state, "taken_pool", None) or []:
        entry = (ratings or {}).get(card.get("arena_id")) or {}
        wr = entry.get("ever_drawn_win_rate")
        rows.append({
            "arena_id": card.get("arena_id"),
            "name": card.get("name") or "",
            "cmc": card.get("cmc") or 0,
            "rarity": card.get("rarity") or "",
            "colors": "".join(normalize_colors(card)) or "C",
            "count": card.get("count", 1),
            "wr": None if wr is None else wr * 100,
        })
    rows.sort(key=lambda row: (row["cmc"], row["name"]))
    return rows


_BASIC_LAND_NAMES = frozenset({"Plains", "Island", "Swamp", "Mountain", "Forest"})


def _otag_counts(state, set_code) -> tuple[list[tuple[str, int]], bool]:
    """Per-tag totals across the taken pool, or ([], False) when tag data is absent.

    A card carrying two tags adds its count to both buckets, so bucket sums can
    exceed the number of cards taken. Never raises: this runs inside the SSE render.
    """
    try:
        if not set_code:
            return [], False
        tags_by_name = scryfall_tags.load_tags(set_code)
        tags_by_arena = scryfall_tags.load_arena_tags(set_code)
        if not tags_by_name and not tags_by_arena:
            return [], False
        counts: dict[str, int] = {}
        for card in getattr(state, "taken_pool", None) or []:
            name = card.get("name") or ""
            if name in _BASIC_LAND_NAMES:
                continue
            tags = scryfall_tags.tags_for_card(
                tags_by_name, name, card.get("arena_id"), tags_by_arena
            )
            if not tags:
                continue
            count = card.get("count") or 1
            for tag in tags:
                counts[tag] = counts.get(tag, 0) + count
        return sorted(counts.items(), key=lambda item: (-item[1], item[0])), True
    except Exception as exc:
        logger.debug("otag counts unavailable for %r: %s", set_code, exc)
        return [], False


def render_pack_html(app, state: DraftState, active_fmt: str | None = None, active_ratings: dict | None = None, active_ratings_top: dict | None = None, active_set: str | None = None, advisor_recs: dict | None = None, advisor_mode: bool = False, advisor_lane: str | None = None) -> str:
    """Render the draft pack grid as an HTML string using the Jinja2 template.

    Queries DB for card metadata + owned quantity for all arena_ids in
    state.pack_cards, then renders partials/draft_pack.html.
    Returns a plain HTML string suitable for SSE data payload.

    active_fmt: format string override (e.g. "QuickDraft"); falls back to state.format
    active_ratings: ratings dict override; falls back to state.ratings
    active_ratings_top: top-player ratings dict override; falls back to state.ratings_top
    active_set: set code override (e.g. "TMT"); falls back to state.set_code
    advisor_recs: advisor recommendation dict keyed by arena_id; passed to template
    advisor_mode: rank top picks by advisor score instead of the 17lands metric
    advisor_lane: detected lane label for the header; falls back to advisor_recs.lane
    """
    if advisor_lane is None:
        advisor_lane = getattr(advisor_recs, "lane", None)
    fmt = active_fmt or state.format or "PremierDraft"
    display_set = active_set or state.set_code
    if display_set:
        threading.Thread(
            target=scryfall_tags.harvest_if_stale,
            args=(display_set,),
            daemon=True,
        ).start()
    otag_rows, otag_available = _otag_counts(state, display_set)
    ratings = active_ratings if active_ratings is not None else state.ratings
    arena_ids = state.pack_cards

    db = app.state.db
    templates = app.state.templates
    ratings_available = bool(ratings) and any(
        v is not None
        for entry in ratings.values()
        for v in (entry.values() if isinstance(entry, dict) else [entry])
    )
    # Badges only render for the detected draft's set/format; suppressed
    # entirely while a user override is active.
    override_active = bool(
        getattr(app.state, 'draft_set_override', None)
        or getattr(app.state, 'draft_format_override', None)
    )
    ratings_all = state.ratings_all or {}
    ratings_top = state.ratings_top or {}
    late_cards: set[int] = set()
    top_deltas: dict[int, float] = {}
    for aid in arena_ids:
        all_entry = ratings_all.get(aid) or {}
        top_entry = ratings_top.get(aid) or {}
        avg_seen = all_entry.get('avg_seen')
        if avg_seen is not None and state.pick_num > avg_seen:
            late_cards.add(aid)
        all_gihwr = all_entry.get('ever_drawn_win_rate')
        top_gihwr = top_entry.get('ever_drawn_win_rate')
        if all_gihwr is not None and top_gihwr is not None:
            delta = top_gihwr - all_gihwr
            if delta > 0.05:
                top_deltas[aid] = delta
    if not arena_ids:
        template = templates.env.get_template("partials/draft_pack.html")
        return template.render(
            phase=state.phase.name,
            set_code=display_set,
            format=fmt,
            pack_num=state.pack_num,
            pick_num=state.pick_num,
            cards=[],
            taken_set=set(),
            top_picks=[],
            metric_values={},
            metric_pct=True,
            metric_label='GIHWR',
            ratings_available=ratings_available,
            late_cards=set(),
            top_deltas={},
            advisor_recs=advisor_recs,
            advisor_mode=advisor_mode,
            advisor_lane=advisor_lane,
            pool_rows=_pool_rows(state, ratings),
            otag_counts=otag_rows,
            otag_available=otag_available,
        )
    placeholders = ",".join("?" * len(arena_ids))
    rows = db.execute(
        f"""
        WITH deck_demand AS (
            SELECT
                LOWER(CASE WHEN instr(dl.card_name, ' // ') > 0
                           THEN substr(dl.card_name, 1, instr(dl.card_name, ' // ') - 1)
                           ELSE dl.card_name END) AS name_lower,
                COUNT(DISTINCT dl.deck_id) AS deck_count
            FROM deck_lines dl
            JOIN decks d ON d.id = dl.deck_id AND (d.is_potential = 1 OR d.is_saved = 1)
            WHERE dl.section = 'mainboard'
            GROUP BY name_lower
        )
        SELECT c.arena_id, c.name, c.rarity, c.mana_cost, c.type_line,
               c.image_uri_back, c.is_rebalanced, c.colors,
               COALESCE(col.quantity, 0) AS owned_quantity,
               COALESCE(dd.deck_count, 0) AS deck_demand
        FROM cards c
        LEFT JOIN collection col ON col.arena_id = c.arena_id
        LEFT JOIN deck_demand dd ON dd.name_lower = LOWER(c.name)
        WHERE c.arena_id IN ({placeholders})
        """,
        arena_ids,
    ).fetchall()
    # Build dict keyed by arena_id, then sort by rarity: mythic → rare → uncommon → common
    card_map = {r["arena_id"]: dict(r) for r in rows}
    _RARITY_ORDER = {"mythic": 0, "rare": 1, "uncommon": 2, "common": 3}
    cards = sorted(
        (card_map[aid] for aid in arena_ids if aid in card_map),
        key=lambda c: _RARITY_ORDER.get((c.get("rarity") or "").lower(), 99),
    )

    metric_key = getattr(app.state, 'draft_metric', 'gihwr')
    metric_cfg = METRICS.get(metric_key, METRICS['gihwr'])
    field_name = metric_cfg['field']
    higher_better = metric_cfg['higher_better']
    color_filter = getattr(app.state, 'draft_color_filter', set())

    def _get_val(aid):
        return ratings.get(aid, {}).get(field_name)

    def _on_color(aid):
        if not color_filter:
            return True
        colors = json.loads(card_map.get(aid, {}).get('colors') or '[]')
        return not colors or bool(set(colors) & color_filter)

    rated = [(aid, _get_val(aid)) for aid in arena_ids if _get_val(aid) is not None]
    if advisor_mode and advisor_recs:
        top_picks = sorted(
            (aid for aid in arena_ids if aid in advisor_recs),
            key=lambda aid: advisor_recs[aid].get("score") or 0.0,
            reverse=True,
        )[:3]
    elif color_filter:
        on_color  = sorted([(a, r) for a, r in rated if     _on_color(a)], key=lambda x: x[1], reverse=higher_better)
        off_color = sorted([(a, r) for a, r in rated if not _on_color(a)], key=lambda x: x[1], reverse=higher_better)
        ranked = on_color + off_color
        top_picks = [aid for aid, _ in ranked[:3]]
    else:
        ranked = sorted(rated, key=lambda x: x[1], reverse=higher_better)
        top_picks = [aid for aid, _ in ranked[:3]]

    # Build display values for template overlay
    metric_values = {str(aid): _get_val(aid) for aid in arena_ids}

    template = templates.env.get_template("partials/draft_pack.html")
    return template.render(
        phase=state.phase.name,
        set_code=display_set,
        format=fmt,
        pack_num=state.pack_num,
        pick_num=state.pick_num,
        cards=cards,
        taken_set=set(state.taken_cards),
        top_picks=top_picks,
        metric_values=metric_values,
        metric_pct=metric_cfg['pct'],
        metric_label=metric_cfg['label'],
        ratings_available=ratings_available,
        late_cards=late_cards,
        top_deltas=top_deltas,
        advisor_recs=advisor_recs,
        advisor_mode=advisor_mode,
        advisor_lane=advisor_lane,
        pool_rows=_pool_rows(state, ratings),
        otag_counts=otag_rows,
        otag_available=otag_available,
    )


# ---------------------------------------------------------------------------
# Watchdog bridge — mirrors CollectionFileHandler in src/watcher.py
# ---------------------------------------------------------------------------

class LogScanner(FileSystemEventHandler):
    """Bridges watchdog OS-thread log file events to the asyncio event loop queue."""

    def __init__(self, loop: asyncio.AbstractEventLoop, queue: asyncio.Queue, log_path: Path):
        self._loop = loop
        self._queue = queue
        self._target = str(log_path.resolve())

    def on_modified(self, event):
        if event.is_directory:
            return
        if str(Path(event.src_path).resolve()) != self._target:
            return
        # Only thread-safe call allowed from a non-asyncio thread:
        self._loop.call_soon_threadsafe(self._queue.put_nowait, event.src_path)


# ---------------------------------------------------------------------------
# Asyncio consumer coroutine
# ---------------------------------------------------------------------------

async def log_consumer(app, queue: asyncio.Queue, state: DraftState) -> None:
    """Dequeue log-change events, read new bytes, parse draft events, update state.

    Pushes serialized pack state to app.state.draft_event_queue when state changes.
    Must run as an asyncio task — never call from a watchdog OS thread.
    """
    while True:
        path_str = await queue.get()
        log_path = Path(path_str)
        try:
            # Log rotation guard: if stored offset > current file size, reset
            file_size = log_path.stat().st_size
            if state.file_offset > file_size:
                logger.info("log_scanner: log rotation detected — resetting offset to 0")
                state.file_offset = 0
            # Read new bytes only
            with open(log_path, encoding="utf-8", errors="replace") as f:
                f.seek(state.file_offset)
                new_lines = f.readlines()
                state.file_offset = f.tell()
            prev_phase = state.phase
            changed = False
            for line in new_lines:
                changed |= _process_line(line, state, app)
            # Fetch 17lands ratings when in a draft and (no ratings yet OR format changed).
            set_override = getattr(app.state, 'draft_set_override', None)
            fmt_override = getattr(app.state, 'draft_format_override', None)
            active_set = set_override or state.set_code
            active_fmt = fmt_override or state.format or "PremierDraft"
            format_changed = state.last_fetched_format != active_fmt
            if (state.phase in (DraftPhase.DRAFT_STARTED, DraftPhase.PACK_OFFERED)
                    and (not state.ratings or format_changed)
                    and active_set):
                try:
                    ratings_all = await get_ratings(active_set, active_fmt, user_group="all")
                    ratings_top = await get_ratings(active_set, active_fmt, user_group="top")
                    user_group = getattr(app.state, 'draft_user_group', 'all')
                    state.ratings = ratings_all if user_group == "all" else ratings_top
                    state.ratings_all = ratings_all
                    state.ratings_top = ratings_top
                    state.last_fetched_format = active_fmt
                except Exception:
                    logger.exception("log_scanner: failed to fetch 17lands ratings")
            if changed:
                advisor_mode = getattr(app.state, "draft_advisor_mode", "simple") == "mtg_draft"
                if advisor_mode:
                    await asyncio.to_thread(warm_advisor_cache, app, state.set_code, state.format, list(state.taken_pool))
                advisor_recs = compute_advisor_recs(app, state, state.pack_cards, state.pick_num, state.pack_num, state.set_code, state.format)
                html_string = render_pack_html(app, state, active_fmt=active_fmt, active_set=set_override, advisor_recs=advisor_recs, advisor_mode=advisor_mode)
                if hasattr(app.state, "draft_event_queue"):
                    app.state.draft_event_queue.put_nowait(html_string)
        except Exception:
            logger.exception("log_scanner: error processing log event")


# ---------------------------------------------------------------------------
# Startup helper — parallel to start_watcher() in src/watcher.py
# ---------------------------------------------------------------------------

def _process_log_file(log_path: Path, state: DraftState, app=None) -> bool:
    """Synchronously read new log lines and update state. Returns True if state changed."""
    try:
        file_size = log_path.stat().st_size
        if state.file_offset > file_size:
            state.file_offset = 0
        with open(log_path, encoding="utf-8", errors="replace") as f:
            f.seek(state.file_offset)
            new_lines = f.readlines()
            state.file_offset = f.tell()
        changed = False
        for line in new_lines:
            changed |= _process_line(line, state, app)
        return changed
    except Exception:
        logger.exception("log_scanner: error in initial read")
        return False


async def start_draft_scanner(app, log_path: Path, state: DraftState) -> None:
    """Start the watchdog Observer and the asyncio log consumer coroutine.

    Stores observer and queue on app.state so shutdown() can stop the observer.
    Does an immediate synchronous read so state is updated before we return.
    """
    loop = asyncio.get_running_loop()
    queue: asyncio.Queue = asyncio.Queue()

    handler = LogScanner(loop, queue, log_path)
    observer = Observer()
    observer.schedule(handler, path=str(log_path.parent.resolve()), recursive=False)
    observer.start()

    app.state.draft_observer = observer
    app.state.draft_log_queue = queue

    # Also process Player-prev.log if it exists (log rotation)
    prev_log = log_path.with_name(log_path.name.replace('.log', '-prev.log'))
    if prev_log.exists():
        logger.info("log_scanner: also scanning prev log %s", prev_log)
        _process_log_file(prev_log, state, app)
        # Reset offset after prev-log scan so current log is not skipped
        state.file_offset = 0

    # Initial sync read - advances file_offset to EOF so the consumer only
    # sees newly appended lines. Pre-existing pack cards already in the log
    # at scanner startup are delivered to the browser via pack_update so the
    # browser sees packs that arrived before "Start Listening" was clicked.
    changed = _process_log_file(log_path, state, app)
    if changed and state.pack_cards:
        if state.pack_cards and not state.ratings and state.set_code:
            try:
                ratings_all = await get_ratings(state.set_code, state.format, user_group="all")
                ratings_top = await get_ratings(state.set_code, state.format, user_group="top")
                state.ratings = ratings_all if ratings_all is not None else ratings_top
                state.ratings_all = ratings_all
                state.ratings_top = ratings_top
                state.last_fetched_format = state.format
            except Exception:
                logger.exception("log_scanner: failed to fetch 17lands ratings")
        advisor_mode = getattr(app.state, "draft_advisor_mode", "simple") == "mtg_draft"
        display_set = getattr(app.state, 'draft_set_override', None) or state.set_code
        if advisor_mode:
            await asyncio.to_thread(warm_advisor_cache, app, state.set_code, state.format, list(state.taken_pool))
        advisor_recs = compute_advisor_recs(app, state, state.pack_cards, state.pick_num, state.pack_num, state.set_code, state.format)
        app.state.draft_event_queue.put_nowait(
            render_pack_html(app, state, state.format, state.ratings, None, display_set, advisor_recs=advisor_recs, advisor_mode=advisor_mode)
        )

    # Trigger async consumer for future changes
    queue.put_nowait(str(log_path.resolve()))
    asyncio.create_task(log_consumer(app, queue, state))
    logger.info("log_scanner: started watching %s (state id=%d, app.state.draft_state id=%d)",
                log_path, id(state), id(app.state.draft_state))
