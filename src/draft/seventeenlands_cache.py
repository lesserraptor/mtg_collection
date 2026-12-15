import json
import sqlite3
import statistics
import time
import logging
from typing import Dict, List, Optional

import httpx

BASE_URL = "https://www.17lands.com"
CACHE_VERSION = "v2"
ARCHETYPE_CACHE_VERSION = "archetype:v1"

# Real HTTP fetches made by this process; a warm cache must leave it at 0.
fetch_count = 0

logger = logging.getLogger(__name__)

_FIELD_MAP = {
    "gihwr": "ever_drawn_win_rate",
    "ohwr": "opening_hand_win_rate",
    "iwd": "drawn_improvement_win_rate",
    "gwr": "win_rate",
    "ata": "avg_pick",
    "alsa": "avg_seen",
}

_DECK_FIELDS = ("gihwr", "ohwr", "iwd", "gwr", "ata", "alsa")
_DEFAULTS = (54.0, 4.0)
_COLOR_ORDER = {color: index for index, color in enumerate("WUBRG")}
_SUPERTYPES = {"Legendary", "Snow", "World", "Ongoing", "Elite", "Host"}


def _as_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_percent(value):
    return _as_float(value) * 100.0


def _normalize_pair(pair):
    if not isinstance(pair, str):
        return None
    colors = {char for char in pair.upper() if char in _COLOR_ORDER}
    if len(colors) != 2:
        return None
    return "".join(sorted(colors, key=lambda color: _COLOR_ORDER[color]))


def _archetype_stats(card):
    return {
        "gihwr": _as_percent(card.get("ever_drawn_win_rate")),
        "ohwr": _as_percent(card.get("opening_hand_win_rate")),
        "iwd": _as_percent(card.get("drawn_improvement_win_rate")),
        "gwr": _as_percent(card.get("win_rate")),
        "ata": _as_float(card.get("avg_pick")),
        "alsa": _as_float(card.get("avg_seen")),
        "samples": int(_as_float(card.get("ever_drawn_game_count"))),
    }


def _unwrap_cards(raw):
    cards = raw
    if isinstance(cards, dict):
        for key in ("data", "card_data", "cards"):
            if isinstance(cards.get(key), list):
                cards = cards[key]
                break
        else:
            if all(isinstance(value, dict) for value in cards.values()):
                cards = list(cards.values())
            else:
                return None
    if not isinstance(cards, list):
        return None
    return [card for card in cards if isinstance(card, dict)]


def normalize_colors(card):
    raw = card.get("colors")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            raw = list(raw)
    if not isinstance(raw, list):
        raw = list(str(card.get("color") or ""))
    colors = {
        str(color).upper()
        for color in raw
        if str(color).strip().upper() in _COLOR_ORDER
    }
    return sorted(colors, key=lambda color: _COLOR_ORDER[color])


def normalize_types(card):
    entries = card.get("types")
    if isinstance(entries, str):
        entries = [entries]
    elif not isinstance(entries, list):
        entries = []
    if not entries:
        type_line = card.get("type_line") or ""
        if type_line:
            entries = [type_line]
    base_types = []
    for entry in entries:
        if not isinstance(entry, str):
            continue
        front = entry.replace("—", "-").split(" - ", 1)[0]
        for token in front.split():
            if token in _SUPERTYPES:
                continue
            if token not in base_types:
                base_types.append(token)
    return base_types


class SeventeenLandsCache:
    def __init__(self, db_path, memory_cache=None):
        self.db_path = str(db_path)
        self.memory_cache = memory_cache if memory_cache is not None else {}
        self.api_calls = 0
        self._raw_cache = {}
        self._archetype_cache = {}

        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS draft_advisor_cache ("
                "key TEXT PRIMARY KEY, value JSON, "
                "updated_at TEXT DEFAULT CURRENT_TIMESTAMP)"
            )
            conn.commit()
        finally:
            conn.close()

    @staticmethod
    def cache_key(set_code, format, user_group="all", time_period="ALL_TIME", color=None):
        key = f"{CACHE_VERSION}:{set_code}:{format}"
        if user_group and user_group != "all":
            key = f"{key}:{user_group}"
        if time_period and time_period != "ALL_TIME":
            key = f"{key}:{time_period}"
        if color:
            key = f"{key}:{color}"
        return key

    def fetch_set_ratings(
        self,
        set_code,
        format,
        allow_fetch=True,
        user_group="all",
        time_period="ALL_TIME",
        color=None,
    ):
        key = self.cache_key(set_code, format, user_group, time_period, color)
        if key in self.memory_cache:
            return self.memory_cache[key]

        raw = self._read_raw(key)
        if raw is None:
            if not allow_fetch:
                return []
            raw = self._fetch_from_api(
                set_code, format, user_group, time_period, color
            )
            if not raw:
                return []
            self._write_raw(key, raw)

        self._raw_cache[key] = raw
        normalized = [
            self._normalize_card(card) for card in raw if isinstance(card, dict)
        ]
        self.memory_cache[key] = normalized
        return normalized

    def read_raw(self, set_code, format):
        key = self.cache_key(set_code, format)
        if key in self._raw_cache:
            return self._raw_cache[key]
        raw = self._read_raw(key)
        if raw is not None:
            self._raw_cache[key] = raw
        return raw

    @staticmethod
    def archetype_cache_key(set_code, format, pair):
        return f"{ARCHETYPE_CACHE_VERSION}:{str(set_code).upper()}:{format}:{pair}"

    def fetch_archetype_ratings(self, set_code, format, pair, allow_fetch=True):
        pair = _normalize_pair(pair)
        if not pair:
            return {}
        key = self.archetype_cache_key(set_code, format, pair)
        if key in self._archetype_cache:
            return self._archetype_cache[key]

        try:
            ratings = self._read_archetype(key)
        except sqlite3.Error:
            return {}
        if ratings is None:
            if not allow_fetch:
                return {}
            raw = self._fetch_archetype_from_api(set_code, format, pair)
            ratings = {}
            for card in raw:
                name = card.get("name")
                if name:
                    ratings[name] = _archetype_stats(card)
            if not ratings:
                return {}
            self._write_archetype(key, ratings)

        self._archetype_cache[key] = ratings
        return ratings

    def _read_archetype(self, key):
        conn = sqlite3.connect(self.db_path)
        try:
            row = conn.execute(
                "SELECT value FROM draft_advisor_cache WHERE key = ?", (key,)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        try:
            raw = json.loads(row[0])
        except (ValueError, TypeError):
            return None
        return raw if isinstance(raw, dict) else None

    def _write_archetype(self, key, ratings):
        payload = json.dumps(ratings)
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "INSERT OR REPLACE INTO draft_advisor_cache (key, value) VALUES (?, ?)",
                (key, payload),
            )
            conn.commit()
        finally:
            conn.close()

    def _fetch_archetype_from_api(self, set_code, format, pair):
        global fetch_count
        params = {
            "expansion": str(set_code).upper(),
            "event_type": format,
            "time_period": "ALL_TIME",
            "colors": pair,
        }
        try:
            with httpx.Client(timeout=15.0) as client:
                self.api_calls += 1
                fetch_count += 1
                resp = client.get(f"{BASE_URL}/api/card_data", params=params)
                resp.raise_for_status()
                raw = resp.json()
        except Exception:
            return []
        cards = _unwrap_cards(raw)
        return cards if cards is not None else []
    def _read_raw(self, key):
        conn = sqlite3.connect(self.db_path)
        try:
            row = conn.execute(
                "SELECT value FROM draft_advisor_cache WHERE key = ?", (key,)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        try:
            raw = json.loads(row[0])
        except (ValueError, TypeError):
            return None
        return raw if isinstance(raw, list) else None

    def _write_raw(self, key, raw):
        payload = json.dumps(raw)
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "INSERT OR REPLACE INTO draft_advisor_cache (key, value) VALUES (?, ?)",
                (key, payload),
            )
            conn.commit()
        finally:
            conn.close()

    def get_card(self, name):
        for cards in self.memory_cache.values():
            for card in cards:
                if card.get("name") == name:
                    return card

        for card in self._cached_db_cards():
            if card.get("name") == name:
                return card
        return None

    def cached_cards(self):
        cards = []
        seen = set()

        def add(card):
            key = card.get("arena_id")
            if key is None:
                key = ("name", card.get("name"))
            if key in seen:
                return
            seen.add(key)
            cards.append(card)

        for cached in self.memory_cache.values():
            for card in cached:
                add(card)
        for card in self._cached_db_cards():
            add(card)
        return cards

    def _cached_db_cards(self):
        conn = sqlite3.connect(self.db_path)
        try:
            rows = conn.execute(
                "SELECT value FROM draft_advisor_cache WHERE key LIKE ?",
                (f"{CACHE_VERSION}:%",),
            ).fetchall()
        finally:
            conn.close()

        cards = []
        for (value,) in rows:
            try:
                raw = json.loads(value)
            except (ValueError, TypeError):
                continue
            if not isinstance(raw, list):
                continue
            cards.extend(
                self._normalize_card(card) for card in raw if isinstance(card, dict)
            )
        return cards

    def _fetch_from_api(
        self, set_code, format, user_group="all", time_period="ALL_TIME", color=None
    ):
        global fetch_count
        url = f"{BASE_URL}/api/card_data"
        params = {
            "expansion": set_code.upper(),
            "event_type": format,
            "time_period": time_period,
        }
        if user_group and user_group != "all":
            params["user_group"] = user_group
        if color:
            params["colors"] = color
        try:
            with httpx.Client(timeout=15.0) as client:
                self.api_calls += 1
                fetch_count += 1
                resp = client.get(url, params=params)
                resp.raise_for_status()
                raw = resp.json()
        except Exception:
            return None

        return _unwrap_cards(raw)

    def _normalize_card(self, card):
        image_uris = card.get("image_uris") or {}
        image_uri = (
            image_uris.get("normal")
            or image_uris.get("large")
            or card.get("image_uri")
            or card.get("url")
            or ""
        )

        arena_id = card.get("mtga_id")
        if arena_id is None:
            arena_id = card.get("arena_id")
        if arena_id is not None:
            try:
                arena_id = int(arena_id)
            except (ValueError, TypeError):
                arena_id = None

        gihwr = _as_percent(card.get("ever_drawn_win_rate"))
        ohwr = _as_percent(card.get("opening_hand_win_rate"))
        iwd = _as_percent(card.get("drawn_improvement_win_rate"))
        gwr = _as_percent(card.get("win_rate"))
        ata = _as_float(card.get("avg_pick"))
        alsa = _as_float(card.get("avg_seen"))
        samples = int(_as_float(card.get("ever_drawn_game_count")))

        return {
            "name": card.get("name", ""),
            "colors": normalize_colors(card),
            "types": normalize_types(card),
            "type_line": card.get("type_line") or "",
            "mana_cost": card.get("mana_cost") or "",
            "cmc": card.get("cmc"),
            "oracle_text": card.get("oracle_text") or "",
            "set_code": card.get("set") or card.get("set_code") or "",
            "rarity": card.get("rarity") or "",
            "image_uri_front": image_uri,
            "deck_colors": {
                "All Decks": {
                    "gihwr": gihwr,
                    "ohwr": ohwr,
                    "iwd": iwd,
                    "gwr": gwr,
                    "ata": ata,
                    "alsa": alsa,
                    "samples": samples,
                }
            },
            "tags": [],
            "arena_id": arena_id,
            "gihwr": gihwr,
            "ohwr": ohwr,
            "iwd": iwd,
            "gwr": gwr,
            "ata": ata,
            "alsa": alsa,
        }


class MtgDraftMetrics:
    def __init__(self, cache):
        self.cache = cache
        self._metrics_cache = {}

    def get_metrics(self, color, field):
        cache_key = (color, field)
        if cache_key in self._metrics_cache:
            return self._metrics_cache[cache_key]

        cards = self.cache.cached_cards()
        if not cards:
            return _DEFAULTS

        values = []
        processed = set()
        for card in cards:
            name = card.get("name")
            if not name or name in processed:
                continue
            processed.add(name)

            deck_stats = card.get("deck_colors") or {}
            color_stats = deck_stats.get(color)
            if not isinstance(color_stats, dict):
                continue
            value = color_stats.get(field)
            if value is None:
                continue
            try:
                value = float(value)
            except (ValueError, TypeError):
                continue
            if value != 0.0:
                values.append(round(value, 2))

        if values:
            result = (statistics.mean(values), statistics.pstdev(values))
        else:
            result = (0.0, 0.0)
        self._metrics_cache[cache_key] = result
        return result
