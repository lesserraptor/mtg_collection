import sys
from pathlib import Path

_APP_ROOT = Path(__file__).resolve().parents[2]              # .../mtg
_MTGA_DRAFT_ROOT = str(_APP_ROOT.parent / "mtg_draft" / "MTGA_Draft_17Lands")
_MTGA_DRAFT_SRC = str(_APP_ROOT.parent / "mtg_draft" / "MTGA_Draft_17Lands" / "src")

for _path in (_MTGA_DRAFT_SRC, _MTGA_DRAFT_ROOT):
    if _path not in sys.path:
        sys.path.insert(0, _path)

# mtg_draft's engine.py internally imports `from src.advisor.schema import ...`.
# mtg's `src` package is already in sys.modules (no `advisor` subpackage), so we
# temporarily swap it out so engine.py resolves `src` to mtg_draft's src, then restore.
_mtg_src = sys.modules.pop("src", None)
from advisor.engine import DraftAdvisor  # noqa: E402
if _mtg_src is not None:
    sys.modules["src"] = _mtg_src
else:
    sys.modules.pop("src", None)

from . import scryfall_tags
from .seventeenlands_cache import MtgDraftMetrics, normalize_types

_DECK_FIELDS = ("gihwr", "ohwr", "iwd", "gwr", "ata", "alsa")
# The engine only forwards `tags` into its Recommendation, so encode the arena
# id there to map each recommendation back to its card without a name join.
_ARENA_TAG_PREFIX = "__arena_id__:"


def _arena_id_from_tags(tags):
    for tag in tags or []:
        if isinstance(tag, str) and tag.startswith(_ARENA_TAG_PREFIX):
            try:
                return int(tag[len(_ARENA_TAG_PREFIX):])
            except ValueError:
                return None
    return None


class DraftAdvisorAdapter:
    def __init__(self, cache, set_code: str, format: str, arena_id_to_card: dict):
        self.cache = cache
        self.set_code = set_code
        self.format = format
        self.arena_id_to_card = arena_id_to_card
        self.taken = []

        self.metrics = MtgDraftMetrics(cache)

        self._tags_by_arena_id = scryfall_tags.load_arena_tags(set_code)
        self._tags_by_name = scryfall_tags.load_tags(set_code)

        self._cache_cards = {}
        try:
            for card in cache.fetch_set_ratings(set_code, format, allow_fetch=False):
                arena_id = card.get("arena_id")
                if arena_id is not None:
                    self._cache_cards[arena_id] = card
        except Exception:
            self._cache_cards = {}

        self.last_lane = "All Decks"
        self.last_lane_colors = []
        self._archetype_pair = None
        self._archetype_payload = {}

    def evaluate_pack(self, arena_ids: list[int], pick: int, pack: int) -> list[dict]:
        advisor = DraftAdvisor(self.metrics, self.taken)
        self.last_lane = advisor.main_archetype
        self.last_lane_colors = list(advisor.main_colors)

        self._archetype_pair = None
        self._archetype_payload = {}
        if self.last_lane != "All Decks":
            payload = self._load_archetype(self.last_lane)
            if payload:
                self._archetype_pair = self.last_lane
                self._archetype_payload = payload
                advisor.pool = [self._with_archetype(card) for card in advisor.pool]

        pack_cards = [self._build_card(arena_id) for arena_id in arena_ids]

        for card in pack_cards:
            deck_colors = card.get("deck_colors")
            if not isinstance(deck_colors, dict):
                deck_colors = {}
                card["deck_colors"] = deck_colors
            all_decks = deck_colors.get("All Decks")
            if not isinstance(all_decks, dict):
                all_decks = {}
                deck_colors["All Decks"] = all_decks
            for field in _DECK_FIELDS:
                all_decks.setdefault(field, 0.0)

            tags = card.get("tags")
            if not isinstance(tags, list):
                tags = []
            card["tags"] = tags + [f"{_ARENA_TAG_PREFIX}{card.get('arena_id')}"]

        recommendations = advisor.evaluate_pack(
            pack_cards, current_pick=pick, current_pack=pack
        )

        by_arena_id = {card.get("arena_id"): card for card in pack_cards}
        results = []
        for rec in recommendations:
            arena_id = _arena_id_from_tags(getattr(rec, "tags", []))
            source = by_arena_id.get(arena_id, {})
            results.append(
                {
                    "card_name": rec.card_name,
                    "score": rec.contextual_score,
                    "z_score": getattr(rec, "z_score", 0.0),
                    "wheel_chance": getattr(rec, "wheel_chance", 0.0),
                    "reasoning": list(rec.reasoning),
                    "is_elite": rec.is_elite,
                    "arena_id": arena_id,
                    "colors": source.get("colors", []),
                    "cmc": source.get("cmc"),
                    "type_line": source.get("type_line", ""),
                }
            )
        return results

    def set_taken(self, cards: list[dict]) -> None:
        self.taken = self._pool_entries(cards)

    def detect_lane(self, cards: list[dict] | None = None) -> tuple[str, list[str]]:
        pool = self.taken if cards is None else self._pool_entries(cards)
        advisor = DraftAdvisor(self.metrics, pool)
        return advisor.main_archetype, list(advisor.main_colors)

    def _pool_entries(self, cards: list[dict]) -> list[dict]:
        aggregated: dict = {}
        for card in cards:
            arena_id = card.get("arena_id")
            copies = int(card.get("count") or 1)
            existing = aggregated.get(arena_id)
            if existing is not None:
                aggregated[arena_id] = {**existing, "count": existing["count"] + copies}
                continue
            entry = self._normalize_card(dict(card), arena_id)
            if not entry.get("deck_colors"):
                cached = self._cache_cards.get(arena_id) or {}
                entry["deck_colors"] = self._copy_deck_colors(cached.get("deck_colors"))
            entry["count"] = copies
            aggregated[arena_id] = entry
        return list(aggregated.values())

    def _load_archetype(self, pair: str) -> dict:
        fetch = getattr(self.cache, "fetch_archetype_ratings", None)
        if fetch is None:
            return {}
        ratings = fetch(self.set_code, self.format, pair, allow_fetch=False)
        return ratings if isinstance(ratings, dict) else {}

    @staticmethod
    def _copy_deck_colors(deck_colors) -> dict:
        if not isinstance(deck_colors, dict):
            return {}
        return {
            label: dict(stats) if isinstance(stats, dict) else stats
            for label, stats in deck_colors.items()
        }

    def _with_archetype(self, card: dict) -> dict:
        if not self._archetype_pair:
            return card
        stats = self._archetype_payload.get(card.get("name"))
        if not isinstance(stats, dict):
            return card
        deck_colors = self._copy_deck_colors(card.get("deck_colors"))
        deck_colors[self._archetype_pair] = dict(stats)
        return {**card, "deck_colors": deck_colors}

    def _build_card(self, arena_id: int) -> dict:
        base = dict(self.arena_id_to_card.get(arena_id, {}))
        if isinstance(base.get("tags"), list):
            base["tags"] = list(base["tags"])
        cached = self._cache_cards.get(arena_id)
        if cached:
            if "deck_colors" not in base:
                base["deck_colors"] = self._copy_deck_colors(cached.get("deck_colors"))
            base.setdefault("colors", cached.get("colors", []))
        return self._with_archetype(self._normalize_card(base, arena_id))

    def _normalize_card(self, card: dict, arena_id: int | None) -> dict:
        card["arena_id"] = arena_id
        card["colors"] = self._normalize_colors(card.get("colors", []))
        if not card.get("types"):
            card["types"] = normalize_types(card)
        card["rarity"] = card.get("rarity") or ""
        tags = self._tags_by_arena_id.get(arena_id)
        if not tags:
            tags = self._tags_by_name.get(card.get("name"))
        card["tags"] = list(tags) if tags else []
        card.setdefault("deck_colors", {})
        card.setdefault("type_line", "")
        card.setdefault("mana_cost", "")
        card.setdefault("cmc", None)
        card.setdefault("oracle_text", "")
        card.setdefault("name", "Unknown")
        return card

    @staticmethod
    def _normalize_colors(colors) -> list:
        if colors is None:
            return []
        if isinstance(colors, str):
            import json
            try:
                colors = json.loads(colors)
            except (json.JSONDecodeError, TypeError):
                colors = list(colors.upper())
        if isinstance(colors, str):
            return list(colors.upper())
        return [str(c).upper() for c in colors]
