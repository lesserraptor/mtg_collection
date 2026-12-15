"""Harvest Scryfall Oracle Tags (otag) per set into a local cache.

Tags are read from disk on the render path; only ``harvest`` performs HTTP.
"""

import json
import logging
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List
from urllib.parse import quote

import httpx

from src.config import DATA_DIR

BASE_URL = "https://api.scryfall.com/cards/search"
CACHE_DIR = DATA_DIR / "scryfall_otags"

_HEADERS = {
    "User-Agent": "MTGADraftTool/5.0 (Educational Tool)",
    "Accept": "application/json",
}

# Real HTTP fetches made by this module; the render path must leave it at 0.
scryfall_fetch_count = 0

OTAG_QUERIES = {
    "removal": "otag:removal OR otag:board-wipe OR otag:pacifism OR otag:counterspell OR otag:bounce OR otag:edict OR otag:burn",
    "combat_trick": "otag:combat-trick OR otag:pump-spell",
    "enhancement": "otag:aura OR otag:equipment OR otag:vehicle",
    "fixing_ramp": "otag:mana-fixing OR otag:fetchland OR otag:mana-dork OR otag:mana-rock OR otag:treasure OR otag:ramp",
    "card_advantage": "otag:card-draw OR otag:card-selection OR otag:recursion OR otag:tutor OR otag:cantrip OR kw:investigate OR kw:surveil",
    "evasion": "otag:evasion OR kw:flying OR kw:menace OR kw:trample",
    "mana_sink": "otag:mana-sink",
    "token_maker": "otag:token-generator",
    "lifegain": "otag:lifegain OR kw:lifelink",
    "protection": "otag:hexproof-granter OR otag:indestructible-granter OR otag:protection-spell OR otag:blink OR otag:flicker",
    "hate": "otag:graveyard-hate OR otag:artifact-destruction OR otag:enchantment-destruction",
}

_tag_memo: dict = {}

_CACHE_MAX_AGE_SECONDS = 12 * 60 * 60

_INFLIGHT_SETS: set = set()
_INFLIGHT_LOCK = threading.Lock()

logger = logging.getLogger(__name__)


def clear_memo() -> None:
    _tag_memo.clear()


def _memo_key(set_code: str) -> tuple:
    return (str(CACHE_DIR), set_code.strip().lower())


def _cache_path(set_code: str) -> Path:
    safe = set_code.strip().lower().replace(" ", "")
    return CACHE_DIR / f"{safe}_otags.json"


def _read_cache(set_code: str) -> dict:
    key = _memo_key(set_code)
    if key in _tag_memo:
        return _tag_memo[key]
    try:
        document = json.loads(_cache_path(set_code).read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        document = {}
    if not isinstance(document, dict):
        document = {}
    _tag_memo[key] = document
    return document


def _fetch_json(url: str) -> tuple[int, dict]:
    try:
        with httpx.Client(timeout=15.0) as client:
            response = client.get(url, headers=_HEADERS)
    except Exception:
        return 0, {}
    if response.status_code == 404:
        return 404, {}
    try:
        payload = response.json()
    except Exception:
        return response.status_code, {}
    return response.status_code, payload if isinstance(payload, dict) else {}


def _copy_map(mapping) -> Dict[str, List[str]]:
    if not isinstance(mapping, dict):
        return {}
    return {
        str(name): list(tags)
        for name, tags in mapping.items()
        if isinstance(tags, list)
    }


def load_tags(set_code: str, allow_fetch: bool = False) -> Dict[str, List[str]]:
    document = _read_cache(set_code)
    return _copy_map(document.get("by_name"))


def load_arena_tags(set_code: str, allow_fetch: bool = False) -> Dict[int, List[str]]:
    document = _read_cache(set_code)
    result: Dict[int, List[str]] = {}
    for raw_id, tags in (document.get("by_arena_id") or {}).items():
        if not isinstance(tags, list):
            continue
        try:
            arena_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        result[arena_id] = list(tags)
    return result


def normalise_card_name(name) -> str:
    folded = str(name or "").replace("///", "//")
    return re.sub(r"\s*//\s*", " // ", folded).strip().lower()


def tags_for_card(
    tags_by_name: Dict[str, List[str]],
    card_name,
    arena_id,
    arena_tags: Dict[int, List[str]] | None,
) -> List[str]:
    """Tags for a card by name, then by its front face, then by arena id.

    Double-faced cards are cached under their full ``A // B`` name while pool and
    deck rows carry only the front face, so the front face is the fallback before
    the arena map.
    """
    wanted = normalise_card_name(card_name)
    if not wanted:
        return []
    wanted_front = wanted.split(" // ")[0]
    front_tags = None
    for name, tags in tags_by_name.items():
        if not tags:
            continue
        norm = normalise_card_name(name)
        if norm == wanted:
            return list(tags)
        if front_tags is None and norm.split(" // ")[0] == wanted_front:
            front_tags = tags
    if front_tags is not None:
        return list(front_tags)
    tags = (arena_tags or {}).get(arena_id)
    return list(tags) if tags else []


def _record(by_name: dict, by_arena_id: dict, card: dict, tag_name: str) -> None:
    name = str(card.get("name", "")).replace("///", "//")
    if name:
        names = by_name.setdefault(name, [])
        if tag_name not in names:
            names.append(tag_name)

    arena_id = card.get("arena_id")
    if arena_id is None:
        return
    try:
        arena_key = str(int(arena_id))
    except (TypeError, ValueError):
        return
    tags = by_arena_id.setdefault(arena_key, [])
    if tag_name not in tags:
        tags.append(tag_name)


def _fetch_query(url: str, tag_name: str, by_name: dict, by_arena_id: dict) -> None:
    global scryfall_fetch_count
    retries = 3
    while url:
        scryfall_fetch_count += 1
        status, payload = _fetch_json(url)
        if status == 429:
            if retries <= 0:
                return
            retries -= 1
            time.sleep(3)
            continue
        if status == 404 or status == 0:
            return
        if status >= 400:
            return
        for card in payload.get("data", []):
            if isinstance(card, dict):
                _record(by_name, by_arena_id, card, tag_name)
        url = payload.get("next_page")
        if url:
            time.sleep(0.1)


def _fresh_cache(set_code: str) -> dict:
    try:
        document = json.loads(_cache_path(set_code).read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return {}
    if not isinstance(document, dict):
        return {}
    try:
        fetched = datetime.fromisoformat(str(document.get("fetched_at")))
    except (TypeError, ValueError):
        return {}
    if fetched.tzinfo is None:
        fetched = fetched.replace(tzinfo=timezone.utc)
    age = (datetime.now(timezone.utc) - fetched).total_seconds()
    if 0 <= age < _CACHE_MAX_AGE_SECONDS:
        return document
    return {}


def harvest(set_code: str, force: bool = False) -> dict:
    if not force:
        cached = _fresh_cache(set_code)
        if cached:
            _tag_memo[_memo_key(set_code)] = cached
            return cached

    by_name: Dict[str, List[str]] = {}
    by_arena_id: Dict[str, List[str]] = {}

    for tag_name, query_string in OTAG_QUERIES.items():
        query = f"set:{set_code.upper()} ({query_string})"
        url = f"{BASE_URL}?q={quote(query)}"
        try:
            _fetch_query(url, tag_name, by_name, by_arena_id)
        except Exception as exc:
            logger.warning("Scryfall tag query %r failed: %s", tag_name, exc)
        time.sleep(0.5)

    document = {
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "by_arena_id": by_arena_id,
        "by_name": by_name,
    }

    path = _cache_path(set_code)
    os.makedirs(path.parent, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(document, indent=2), encoding="utf-8")
    os.replace(tmp_path, path)
    _tag_memo[_memo_key(set_code)] = document
    return document


def harvest_if_stale(set_code: str) -> None:
    """Harvest in the background at most once per set; never raises."""
    if not set_code:
        return
    if _fresh_cache(set_code):
        return
    key = set_code.strip().upper()
    with _INFLIGHT_LOCK:
        if key in _INFLIGHT_SETS:
            return
        _INFLIGHT_SETS.add(key)
    try:
        harvest(set_code)
    except Exception as exc:
        logger.debug("Scryfall tag harvest for %r failed: %s", set_code, exc)
    finally:
        with _INFLIGHT_LOCK:
            _INFLIGHT_SETS.discard(key)


def _tag_counts(document: dict) -> tuple[int, int]:
    by_name = _copy_map(document.get("by_name"))
    removal = sum(1 for tags in by_name.values() if "removal" in tags)
    fixing_ramp = sum(1 for tags in by_name.values() if "fixing_ramp" in tags)
    return removal, fixing_ramp


def main(argv: List[str] | None = None) -> int:
    """CLI: harvest one set's otags unless the cache is fresh, then report counts."""
    args = list(sys.argv[1:] if argv is None else argv)
    force = "--force" in args
    positional = [arg for arg in args if not arg.startswith("-")]

    if len(positional) != 1:
        print(
            "usage: python -m src.draft.scryfall_tags <SET_CODE> [--force]",
            file=sys.stderr,
        )
        return 2

    set_code = positional[0]
    path = _cache_path(set_code)

    document = {} if force else _fresh_cache(set_code)
    if document:
        print(f"cached: {path} ({len(_copy_map(document.get('by_name')))} cards)")
    else:
        document = harvest(set_code, force=force)
        print(f"harvested: {path} ({len(_copy_map(document.get('by_name')))} cards)")

    if not path.exists():
        print(f"error: cache missing at {path}", file=sys.stderr)
        return 1

    cards = _copy_map(document.get("by_name"))
    if not cards:
        print(f"error: no tags harvested for {set_code.upper()}", file=sys.stderr)
        return 1

    removal, fixing_ramp = _tag_counts(document)
    print(f"cards: {len(cards)}")
    print(f"removal: {removal}")
    print(f"fixing_ramp: {fixing_ramp}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
