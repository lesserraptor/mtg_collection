"""seventeen_lands.py — Async client for 17lands card ratings API.

Ratings are read from the shared on-disk SeventeenLandsCache the mtg_draft
advisor also uses, so one set/format is fetched once and every consumer reuses
it. Blocking HTTP runs in a worker thread via asyncio.to_thread.
"""

import asyncio
import logging

from src.db.schema import DB_PATH
from src.draft.seventeenlands_cache import SeventeenLandsCache

logger = logging.getLogger(__name__)

# Module-level cache: (set_code_upper, format_str, user_group, time_period, color) → {mtga_id: {field: value}}
_RATINGS_CACHE: dict[tuple[str, str, str, str, str | None], dict[int, dict[str, float | None]]] = {}

_CACHE_FIELDS = {
    "ever_drawn_win_rate": "gihwr",
    "opening_hand_win_rate": "ohwr",
    "drawn_improvement_win_rate": "iwd",
    "win_rate": "gwr",
    "avg_pick": "ata",
    "avg_seen": "alsa",
}

# The shared cache stores win rates as percentages; this client returns fractions.
_PERCENT_FIELDS = {
    "ever_drawn_win_rate",
    "opening_hand_win_rate",
    "drawn_improvement_win_rate",
    "win_rate",
}

_shared_cache: SeventeenLandsCache | None = None


def _get_shared_cache() -> SeventeenLandsCache:
    global _shared_cache
    if _shared_cache is None:
        _shared_cache = SeventeenLandsCache(DB_PATH)
    return _shared_cache


def _to_ratings(cards) -> dict[int, dict[str, float | None]]:
    ratings: dict[int, dict[str, float | None]] = {}
    for card in cards:
        mtga_id = card.get("arena_id")
        if mtga_id is None:
            continue
        entry: dict[str, float | None] = {}
        for field, cache_field in _CACHE_FIELDS.items():
            value = card.get(cache_field)
            if not value:
                entry[field] = None
            elif field in _PERCENT_FIELDS:
                entry[field] = value / 100.0
            else:
                entry[field] = value
        ratings[int(mtga_id)] = entry
    return ratings


async def fetch_ratings(
    set_code: str,
    format_str: str,
    user_group: str = "all",
    time_period: str = "ALL_TIME",
    color: str | None = None,
) -> dict[int, dict[str, float | None]]:
    """Return {mtga_id: {field: value | None}} for the given set + format.

    Reads the shared 17Lands disk cache and fetches only on a cold miss.
    Fields are fractions (0-1) for win rates, raw values for averages.
    """
    cache_key = (set_code.upper(), format_str, user_group, time_period, color)
    if cache_key in _RATINGS_CACHE:
        logger.debug("17lands cache hit: %s %s [%s] [%s]", set_code, format_str, user_group, time_period)
        return _RATINGS_CACHE[cache_key]

    logger.debug("17lands fetch: %s %s [%s] [%s]", set_code, format_str, user_group, time_period)
    cards = await asyncio.to_thread(
        lambda: _get_shared_cache().fetch_set_ratings(
            set_code,
            format_str,
            user_group=user_group,
            time_period=time_period,
            color=color,
        )
    )
    ratings = _to_ratings(cards)
    if not ratings:
        logger.warning("17lands: no ratings for %s/%s [%s]", set_code, format_str, user_group)
        return {}
    _RATINGS_CACHE[cache_key] = ratings
    return ratings


# Keep old name as alias for any callers not yet updated
fetch_gihwr = fetch_ratings


async def get_ratings(
    set_code: str,
    format_str: str,
    user_group: str = "all",
    time_period: str = "ALL_TIME",
    color: str | None = None,
) -> dict[int, dict[str, float | None]]:
    """Return 17lands ratings for a set/format from the shared disk cache."""
    return await fetch_ratings(set_code, format_str, user_group, time_period, color)
