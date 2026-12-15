from dataclasses import dataclass

BASIC_NAMES = {"W": "Plains", "U": "Island", "B": "Swamp", "R": "Mountain", "G": "Forest"}
_DIRECTIONS = ("to-side", "to-main")
SESSION_STATE_VERSION = 4


_PERSISTED_CARD_KEYS = (
    "name",
    "count",
    "types",
    "type_line",
    "mana_cost",
    "cmc",
    "colors",
    "arena_id",
    "gihwr",
    "mana_colors",
)


def _float_or_none(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _str_or_none(value):
    return None if value is None else str(value)


def _version(value):
    try:
        return int(value or 1)
    except (TypeError, ValueError):
        return 1


def _string_list(value):
    if not isinstance(value, (list, tuple)):
        return []
    return [str(item) for item in value]


def _card_map(value):
    if not isinstance(value, dict):
        raise ValueError(f"card map must be an object, got {type(value).__name__}")
    cards = {}
    for name, card in value.items():
        if not isinstance(name, str) or not isinstance(card, dict):
            raise ValueError(f"card row must map a name to an object, got {name!r}")
        cards[name] = card
    return cards


def _persisted_cards(cards):
    return {
        name: {key: card[key] for key in _PERSISTED_CARD_KEYS if key in card}
        for name, card in cards.items()
    }


@dataclass
class DeckVariantState:
    id: str
    label: str
    colors: list[str]
    score: float | None
    record: str | None
    main: dict[str, dict]
    side: dict[str, dict]
    full_stats: dict | None = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "label": self.label,
            "colors": list(self.colors),
            "score": self.score,
            "record": self.record,
            "main": _persisted_cards(self.main),
            "side": _persisted_cards(self.side),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "DeckVariantState":
        if not isinstance(data, dict):
            data = {}
        return cls(
            id=str(data.get("id") or ""),
            label=str(data.get("label") or ""),
            colors=_string_list(data.get("colors")),
            score=_float_or_none(data.get("score")),
            record=_str_or_none(data.get("record")),
            main=_card_map(data.get("main") or {}),
            side=_card_map(data.get("side") or {}),
        )


@dataclass
class DeckBuilderSession:
    pool_signature: tuple[str, ...]
    variants: dict[str, DeckVariantState]
    active_id: str | None
    cache: object | None = None
    context: tuple[str, str] = ("", "")
    engine_failed: bool = False
    state_version: int = SESSION_STATE_VERSION

    def to_dict(self) -> dict:
        return {
            "pool_signature": list(self.pool_signature),
            "variants": [variant.to_dict() for variant in self.variants.values()],
            "active_id": self.active_id,
            "context": list(self.context),
            "engine_failed": bool(self.engine_failed),
            "state_version": int(self.state_version),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "DeckBuilderSession":
        if not isinstance(data, dict):
            data = {}
        variants: dict[str, DeckVariantState] = {}
        entries = data.get("variants")
        for entry in entries if isinstance(entries, (list, tuple)) else ():
            if not isinstance(entry, dict) or not entry.get("id"):
                continue
            variant = DeckVariantState.from_dict(entry)
            if variant.id:
                variants[variant.id] = variant
        active_id = data.get("active_id")
        if not isinstance(active_id, str) or active_id not in variants:
            active_id = next(iter(variants), None)
        context = data.get("context")
        context = context if isinstance(context, (list, tuple)) else ()
        if len(context) != 2:
            context = ("", "")
        signature = data.get("pool_signature")
        pool = (
            tuple(str(part) for part in signature)
            if isinstance(signature, (list, tuple))
            else ()
        )
        return cls(
            pool_signature=pool,
            variants=variants,
            active_id=active_id,
            context=(_str_or_none(context[0]) or "", _str_or_none(context[1]) or ""),
            engine_failed=bool(data.get("engine_failed", False)),
            state_version=_version(data.get("state_version")),
        )


def _count(card):
    return int(card.get("count", 1) or 0)


def _is_basic_of_color(card, color):
    if not is_basic(card):
        return False
    return color in (card.get("colors") or []) or card.get("name") == BASIC_NAMES.get(color)


def move_one(main, side, name, direction):
    if direction not in _DIRECTIONS:
        raise ValueError(f"unknown direction: {direction!r}")
    new_main, new_side = dict(main), dict(side)
    from_map, to_map = (new_main, new_side) if direction == "to-side" else (new_side, new_main)

    entry = from_map.get(name)
    count = _count(entry) if entry is not None else 0
    if not count:
        return new_main, new_side

    if count > 1:
        from_map[name] = {**entry, "count": count - 1}
    else:
        from_map.pop(name)

    existing = to_map.get(name)
    if existing is None:
        to_map[name] = {**entry, "count": 1}
    else:
        to_map[name] = {**existing, "count": _count(existing) + 1}
    return new_main, new_side


def pool_signature(taken_pool):
    return tuple(sorted(f"{c.get('arena_id')}:{c.get('count', 1)}" for c in taken_pool))


def needs_rebuild(session, taken_pool, context=None):
    if session.state_version != SESSION_STATE_VERSION:
        return True
    if session.pool_signature != pool_signature(taken_pool):
        return True
    if not context:
        return False
    set_code, fmt = (tuple(context) + ("", ""))[:2]
    if not set_code:
        # An empty set code means the scanner has not replayed yet (fresh process);
        # comparing would wipe edits that survived a restart.
        return False
    stored = tuple(session.context or ())
    stored_set, stored_fmt = (stored + ("", ""))[:2]
    if not stored_set:
        # Payloads written before the context field existed have no stored
        # context; treating it as unknown keeps the pool-only comparison.
        return False
    return (set_code, fmt) != (stored_set, stored_fmt)


def is_basic(card):
    return "Basic" in (card.get("types") or [])


def land_budget(main):
    """Basics still needed to reach the 40-card target; the deck may exceed 40."""
    spells = 0
    nonbasic_lands = 0
    for card in main.values():
        count = _count(card)
        if "Land" not in (card.get("types") or []):
            spells += count
        elif not is_basic(card):
            nonbasic_lands += count
    return max(0, 40 - spells - nonbasic_lands)


def set_basic_count(main, color, count):
    name = BASIC_NAMES.get(color, "Wastes")
    existing = next(
        (card for card in main.values() if _is_basic_of_color(card, color)), None
    )
    updated = {
        card_name: card
        for card_name, card in main.items()
        if not _is_basic_of_color(card, color)
    }
    count = max(0, int(count))
    if count:
        updated[name] = (
            {**existing, "name": name, "count": count}
            if existing is not None
            else {
                "name": name,
                "count": count,
                "types": ["Land", "Basic"],
                "cmc": 0,
                "colors": [color],
            }
        )
    return updated


def adjust_basic_count(main, color, by):
    current = sum(
        _count(card) for card in main.values() if _is_basic_of_color(card, color)
    )
    return set_basic_count(main, color, current + by)
