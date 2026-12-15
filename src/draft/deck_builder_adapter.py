import copy
import importlib.util
import logging
import re
import sys
from pathlib import Path

from . import scryfall_tags
from .deck_edit_state import BASIC_NAMES, DeckVariantState, is_basic

logger = logging.getLogger(__name__)

_MAX_COPIES_PER_CARD = 60

MANA_SOURCE_KEYS = ("W", "U", "B", "R", "G", "C")
_BASIC_SOURCE_BY_NAME = {
    "Plains": "W",
    "Island": "U",
    "Swamp": "B",
    "Mountain": "R",
    "Forest": "G",
    "Wastes": "C",
}
# A parenthetical that opens with a mana symbol may be a real mana ability
# printed in reminder-style text, so it is kept rather than stripped.
_REMINDER_TEXT_RE = re.compile(r"\((?!\{)[^)]*\)")
_ADD_CLAUSE_RE = re.compile(r"\badds?\b[^.]*", re.IGNORECASE)
_MANA_SYMBOL_RE = re.compile(r"\{([WUBRGC])\}")
_ANY_COLOR_RE = re.compile(
    r"mana of any (?:one )?(?:color|type)"
    r"|mana of (?:that|the chosen) color"
    r"|choose a color"
    r"|in any combination of colors"
    r"|any type that a land you control could produce",
    re.IGNORECASE,
)
_TOKEN_CREATE_RE = re.compile(r"\bcreate\b[^.]*", re.IGNORECASE)
_TOKEN_OWNER_PREFIX_RE = re.compile(
    r"\b(?:they|target opponent|that player)\b", re.IGNORECASE
)
_TOKEN_OWNER_WINDOW = 60
_TOKEN_COLORS = {"treasure": "WUBRG", "gold": "WUBRG", "heartwood": "RG"}

_APP_ROOT = Path(__file__).resolve().parents[2]              # .../mtg
_ENGINE_ROOT = str(_APP_ROOT.parent / "mtg_draft" / "MTGA_Draft_17Lands")
_ENGINE_SRC = str(_APP_ROOT.parent / "mtg_draft" / "MTGA_Draft_17Lands" / "src")


def _engine_imports():
    loaded = {
        "suggest_deck": None,
        "simulate_deck": None,
        "calculate_dynamic_mana_base": None,
        "get_strict_colors": None,
        "calculate_holistic_score": None,
        "estimate_record": None,
        "get_functional_cmc": None,
    }
    try:
        from advisor.deck_builder import suggest_deck

        loaded["suggest_deck"] = suggest_deck
    except Exception:
        pass
    try:
        from advisor.simulator import simulate_deck

        loaded["simulate_deck"] = simulate_deck
    except Exception:
        pass
    try:
        from advisor.mana_base import calculate_dynamic_mana_base, get_strict_colors

        loaded["calculate_dynamic_mana_base"] = calculate_dynamic_mana_base
        loaded["get_strict_colors"] = get_strict_colors
    except Exception:
        pass
    try:
        from advisor.deck_scorer import calculate_holistic_score, estimate_record

        loaded["calculate_holistic_score"] = calculate_holistic_score
        loaded["estimate_record"] = estimate_record
    except Exception:
        pass
    try:
        from card_utils import get_functional_cmc

        loaded["get_functional_cmc"] = get_functional_cmc
    except Exception:
        pass
    return loaded


def _load_engine():
    # The engine's modules import `from src...`, but this project already owns
    # the `src` name; swap it out for the duration of the import and restore it.
    # Its import paths are removed afterwards so a later `import src.*` still
    # resolves to this project whichever side imported first.
    saved_src = sys.modules.pop("src", None)
    added_paths = []
    for path in (_ENGINE_ROOT, _ENGINE_SRC):
        if path not in sys.path:
            sys.path.insert(0, path)
            added_paths.append(path)
    try:
        return _engine_imports()
    finally:
        for path in added_paths:
            sys.path.remove(path)
        if saved_src is not None:
            sys.modules["src"] = saved_src
        else:
            sys.modules.pop("src", None)


_engine = _load_engine()
suggest_deck = _engine["suggest_deck"]
simulate_deck = _engine["simulate_deck"]
calculate_dynamic_mana_base = _engine["calculate_dynamic_mana_base"]
get_strict_colors = _engine["get_strict_colors"]
calculate_holistic_score = _engine["calculate_holistic_score"]
estimate_record = _engine["estimate_record"]
get_functional_cmc = _engine["get_functional_cmc"]

_SEVENTEENLANDS_CACHE = str(_APP_ROOT / "src" / "draft" / "seventeenlands_cache.py")
_spec = importlib.util.spec_from_file_location("seventeenlands_cache", _SEVENTEENLANDS_CACHE)
_seventeenlands_cache = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_seventeenlands_cache)
SeventeenLandsCache = _seventeenlands_cache.SeventeenLandsCache
MtgDraftMetrics = _seventeenlands_cache.MtgDraftMetrics
normalize_colors = _seventeenlands_cache.normalize_colors


class VariantResults(list):
    """The suggestion list plus the simulation stats each variant was scored with.

    The variant dicts keep their six public keys; the stats ride beside the list
    so the session can warm ``full_stats`` without simulating a second time.
    ``engine_failed`` records that the engine raised and only the fallback ran.
    """

    def __init__(self, variants, stats, engine_failed=False):
        super().__init__(variants)
        self.stats = list(stats)
        self.engine_failed = engine_failed


def _cached_deck_colors(cache):
    if cache is None:
        return {}
    try:
        cards = cache.cached_cards()
    except Exception:
        return {}
    ratings = {}
    for card in cards:
        name = card.get("name")
        deck_colors = card.get("deck_colors")
        if name and isinstance(deck_colors, dict) and deck_colors:
            ratings[name] = deck_colors
    return ratings


def _card_gihwr(card, deck_colors):
    value = card.get("gihwr")
    if value is None:
        all_decks = (deck_colors or {}).get("All Decks") or {}
        value = all_decks.get("gihwr")
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _pool_card(card, ratings=None):
    colors = normalize_colors(card)
    type_line = card.get("type_line", "") or ""
    types = [t for t in type_line.replace("—", " ").split() if t]
    deck_colors = card.get("deck_colors") or {}
    if not deck_colors and ratings:
        deck_colors = ratings.get(card.get("name")) or {}
    return {
        "name": card.get("name", ""),
        "colors": colors,
        "type_line": type_line,
        "types": types,
        "mana_cost": card.get("mana_cost", ""),
        "cmc": card.get("cmc", 0),
        "oracle_text": card.get("oracle_text", ""),
        "deck_colors": deck_colors,
        "tags": card.get("tags") or [],
        "count": card.get("count", 1),
        "arena_id": card.get("arena_id"),
        "gihwr": _card_gihwr(card, deck_colors),
        "mana_colors": produced_colors(card),
    }


_MIN_FALLBACK_SPELL_ENTRIES = 15


def _copy_count(card):
    return int(card.get("count", 1) or 0)


def _take_copies(cards, limit):
    taken, remaining = [], limit
    for card in cards:
        if remaining <= 0:
            break
        count = _copy_count(card)
        if count <= 0:
            continue
        take = min(count, remaining)
        taken.append({**card, "count": take})
        remaining -= take
    return taken


def _remaining_copies(pool, deck):
    used = {}
    for card in deck:
        name = card.get("name", "")
        used[name] = used.get(name, 0) + _copy_count(card)
    sideboard = []
    for card in pool:
        name = card.get("name", "")
        count = _copy_count(card)
        drop = min(count, used.get(name, 0))
        used[name] = used.get(name, 0) - drop
        left = count - drop
        if left > 0:
            sideboard.append({**card, "count": left})
    return sideboard


def _spell_colors(spells):
    ordered = []
    for card in spells:
        for color in normalize_colors(card):
            if color not in ordered:
                ordered.append(color)
    return ordered


def _fallback_basic(colors, count):
    color = next((c for c in colors if c in BASIC_NAMES), "W")
    name = BASIC_NAMES[color]
    return {
        "name": name,
        "count": count,
        "type_line": f"Basic Land — {name}",
        "types": ["Land", "Basic"],
        "mana_cost": "",
        "cmc": 0,
        "colors": [color],
        "oracle_text": "",
        "deck_colors": {},
        "tags": [],
    }


def _fallback_deck(pool):
    """A deck-shaped list when the engine cannot suggest one.

    A pool holding at least 15 spell entries gets 23 spell copies plus a mana
    base built from the pool's best non-basics and colour-aware basics, padded
    with a basic land when the engine supplies too few. A pool below that
    threshold keeps every spell copy it has and pads toward 40 with the pool's
    own lands only (never invented basics), labelled with its shortfall.
    """
    if not pool:
        return [], [], "Fallback Deck"
    spells = [c for c in pool if "Land" not in (c.get("types") or [])]
    lands = [c for c in pool if "Land" in (c.get("types") or [])]
    pool_total = sum(_copy_count(c) for c in pool)

    if len(spells) < _MIN_FALLBACK_SPELL_ENTRIES:
        deck = _take_copies(spells, 23)
        used = sum(_copy_count(c) for c in deck)
        deck += _take_copies(lands, max(0, 40 - used))
        return deck, _remaining_copies(pool, deck), f"Pool too small: {pool_total} cards"

    deck_spells = _take_copies(spells, 23)
    spell_count = sum(_copy_count(c) for c in deck_spells)
    land_slots = max(0, 40 - spell_count)

    nonbasics = sorted(
        (c for c in lands if not is_basic(c)), key=lambda c: -_gihwr(c)
    )
    deck_nonbasics = _take_copies(nonbasics, land_slots)
    nonbasic_count = sum(_copy_count(c) for c in deck_nonbasics)
    basic_slots = land_slots - nonbasic_count

    colors = _spell_colors(deck_spells)
    engine_colors = colors
    if get_strict_colors is not None:
        try:
            strict = list(get_strict_colors(_expand_copies(deck_spells)) or [])
        except Exception:
            strict = []
        if strict:
            engine_colors = strict

    basics = {}
    if basic_slots > 0:
        basics = (
            auto_lands(
                _expand_copies(deck_spells),
                _expand_copies(deck_nonbasics),
                engine_colors,
                basic_slots,
            )
            or {}
        )
    basic_cards = [{**card} for card in basics.values()]
    missing = basic_slots - sum(_copy_count(c) for c in basic_cards)
    if missing > 0:
        basic_cards.append(_fallback_basic(engine_colors, missing))

    deck = deck_spells + deck_nonbasics + basic_cards
    total = sum(_copy_count(c) for c in deck)
    label = "Fallback Deck" if total >= 40 else f"Pool too small: {pool_total} cards"
    return deck, _remaining_copies(pool, deck), label


def _record_from_stats(stats, games=7):
    if not stats:
        return None
    win_rate = (
        stats.get("cast_t2", 0) * 0.5
        + stats.get("cast_t3", 0) * 1.0
        + stats.get("cast_t4", 0) * 1.5
        + stats.get("curve_out", 0) * 2.0
        - stats.get("mulligans", 0) * 0.5
        - stats.get("screw_t3", 0) * 1.5
        - stats.get("color_screw_t3", 0) * 2.0
        - stats.get("flood_t5", 0) * 1.5
    )
    win_rate = max(0.0, min(100.0, win_rate))
    wins = int(round(win_rate / 100.0 * games))
    wins = max(0, min(games, wins))
    return f"{wins}-{games - wins}"


def suggest_decks(taken_cards, cache, event_type="PremierDraft", simulate=True):
    ratings = _cached_deck_colors(cache)
    pool = [_pool_card(c, ratings) for c in taken_cards]
    configuration = None
    metrics = MtgDraftMetrics(cache)

    variants = {}
    engine_failed = False
    if suggest_deck is not None:
        try:
            variants = suggest_deck(
                _expand_copies(pool),
                metrics,
                configuration,
                event_type=event_type,
                progress_callback=None,
            ) or {}
        except Exception:
            logger.exception("deck suggestion failed")
            variants = {}
            engine_failed = True

    results = []
    variant_stats = []
    for label, data in variants.items():
        deck_cards = data.get("deck_cards", [])
        sideboard_cards = data.get("sideboard_cards", [])
        stats = data.get("stats")
        if stats is None and simulate and simulate_deck is not None:
            try:
                stats = simulate_deck(deck_cards, iterations=500, seed=0)
            except Exception:
                stats = None
        record = _record_from_stats(stats) if stats else data.get("record")
        results.append({
            "label": label,
            "deck_cards": deck_cards,
            "sideboard_cards": sideboard_cards,
            "rating": data.get("rating", 0.0),
            "record": record,
            "colors": data.get("colors", []),
        })
        variant_stats.append(stats)

    if not results:
        deck, sideboard, fallback_label = _fallback_deck(pool)
        stats = None
        if simulate and deck and simulate_deck is not None:
            try:
                stats = simulate_deck(deck, iterations=500, seed=0)
            except Exception:
                stats = None
        results.append({
            "label": fallback_label,
            "deck_cards": deck,
            "sideboard_cards": sideboard,
            "rating": 0.0,
            "record": _record_from_stats(stats),
            "colors": [],
        })
        variant_stats.append(stats)

    return VariantResults(results, variant_stats, engine_failed=engine_failed)


def _aggregate_cards(cards):
    aggregated = {}
    for card in cards:
        name = card.get("name", "")
        existing = aggregated.get(name)
        if existing is None:
            aggregated[name] = {**card, "count": card.get("count", 1)}
        else:
            aggregated[name] = {**existing, "count": existing["count"] + card.get("count", 1)}
    return aggregated


def build_variant(variant, variant_id, full_stats=None):
    return DeckVariantState(
        id=variant_id,
        label=variant.get("label", ""),
        colors=list(variant.get("colors") or []),
        score=variant.get("rating"),
        record=variant.get("record"),
        main=_aggregate_cards(variant.get("deck_cards", [])),
        side=_aggregate_cards(variant.get("sideboard_cards", [])),
        full_stats=full_stats,
    )


def auto_lands(spells, non_basic_lands, colors, count):
    if calculate_dynamic_mana_base is None:
        return None
    lands = calculate_dynamic_mana_base(
        spells, non_basic_lands, colors, forced_count=count
    )
    return _aggregate_cards(lands or [])


def has_auto_lands():
    return calculate_dynamic_mana_base is not None


def _gihwr(card):
    deck_colors = card.get("deck_colors") or {}
    all_decks = deck_colors.get("All Decks") or {}
    try:
        return float(all_decks.get("gihwr") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _expand_copies(cards):
    expanded = []
    for card in cards:
        count = min(int(card.get("count", 1) or 0), _MAX_COPIES_PER_CARD)
        expanded.extend(
            copy.deepcopy({**card, "count": 1}) for _ in range(count)
        )
    return expanded


def apply_auto_lands(main, side, colors):
    if calculate_dynamic_mana_base is None:
        return None

    spells = {name: card for name, card in main.items() if "Land" not in (card.get("types") or [])}
    nonbasics = {
        name: card
        for name, card in main.items()
        if "Land" in (card.get("types") or []) and not is_basic(card)
    }

    spell_total = sum(int(card.get("count", 1) or 0) for card in spells.values())
    land_slots = max(0, 40 - spell_total)
    ordered = sorted(nonbasics.items(), key=lambda item: -_gihwr(item[1]))

    kept, trimmed, remaining = {}, {}, land_slots
    for name, card in ordered:
        count = int(card.get("count", 1) or 0)
        take = min(count, remaining)
        if take:
            kept[name] = {**card, "count": take}
            remaining -= take
        if count > take:
            trimmed[name] = {**card, "count": count - take}

    spell_list = _expand_copies(spells.values())
    nonbasic_list = _expand_copies(nonbasics.values())
    engine_colors = list(colors or [])
    if get_strict_colors is not None:
        try:
            strict = list(get_strict_colors(spell_list) or [])
        except Exception:
            strict = []
        if strict:
            engine_colors = strict

    kept_total = sum(int(card.get("count", 1) or 0) for card in kept.values())
    basics = auto_lands(spell_list, nonbasic_list, engine_colors, max(0, land_slots - kept_total)) or {}

    new_main = {**spells, **kept}
    for name, card in basics.items():
        existing = new_main.get(name)
        if existing is None:
            new_main[name] = card
        else:
            new_main[name] = {
                **existing,
                "count": int(existing.get("count", 1) or 0) + int(card.get("count", 1) or 0),
            }

    new_side = dict(side)
    for name, card in trimmed.items():
        existing = new_side.get(name)
        if existing is None:
            new_side[name] = card
        else:
            new_side[name] = {
                **existing,
                "count": int(existing.get("count", 1) or 0) + int(card.get("count", 1) or 0),
            }

    return new_main, new_side


def _curve_bucket(cmc):
    return max(1, min(cmc, 6))


def _functional_cmc(card):
    return (
        get_functional_cmc(card)
        if get_functional_cmc is not None
        else int(card.get("cmc") or 0)
    )


def compute_deck_stats(main):
    total = 0
    creatures = 0
    lands = 0
    non_land_total = 0
    non_land_cmc_sum = 0
    pips = {color: 0 for color in "WUBRG"}
    curve = {bucket: 0 for bucket in range(1, 7)}

    for card in main.values():
        count = card.get("count", 1) or 0
        types = card.get("types") or []
        total += count
        if "Creature" in types:
            creatures += count
        if "Land" in types:
            lands += count
            continue

        non_land_total += count
        mana_cost = card.get("mana_cost") or ""
        for color in pips:
            pips[color] += mana_cost.count(f"{{{color}}}") * count
        cmc = _functional_cmc(card)
        curve[_curve_bucket(cmc)] += count
        non_land_cmc_sum += cmc * count

    return {
        "total": total,
        "creatures": creatures,
        "spells": total - lands,
        "lands": lands,
        "pips": pips,
        "curve": curve,
        "avg_cmc": (non_land_cmc_sum / non_land_total) if non_land_total else None,
    }


def compute_curve_split(main):
    creatures = {bucket: 0 for bucket in range(1, 7)}
    non_creatures = {bucket: 0 for bucket in range(1, 7)}

    for card in main.values():
        count = card.get("count", 1) or 0
        types = card.get("types") or []
        if "Land" in types:
            continue
        cmc = _functional_cmc(card)
        bucket = _curve_bucket(cmc)
        if "Creature" in types:
            creatures[bucket] += count
        else:
            non_creatures[bucket] += count

    return {"creatures": creatures, "non_creatures": non_creatures}


def _ordered_colors(colors):
    present = set(colors)
    return [color for color in MANA_SOURCE_KEYS if color in present]


def produced_colors(card):
    """Colours one copy produces; basic lands resolve by name before any text."""
    name = str(card.get("name") or "")
    basic = _BASIC_SOURCE_BY_NAME.get(name)
    if basic:
        return [basic]

    stored = card.get("mana_colors")
    if isinstance(stored, (list, tuple)) and stored:
        return _ordered_colors(str(color) for color in stored)

    text = _REMINDER_TEXT_RE.sub("", card.get("oracle_text") or "")
    found = set()
    add_clauses = _ADD_CLAUSE_RE.findall(text)
    if _ANY_COLOR_RE.search(" ".join(add_clauses)):
        found.update("WUBRG")
    for clause in add_clauses:
        found.update(_MANA_SYMBOL_RE.findall(clause))
    for match in _TOKEN_CREATE_RE.finditer(text):
        prefix_start = max(0, match.start() - _TOKEN_OWNER_WINDOW)
        if _TOKEN_OWNER_PREFIX_RE.search(text[prefix_start : match.start()]):
            continue
        lowered = match.group(0).lower()
        for token, colors in _TOKEN_COLORS.items():
            if token in lowered:
                found.update(colors)
    return _ordered_colors(found)


def compute_mana_sources(main):
    sources = {key: 0 for key in MANA_SOURCE_KEYS}
    for card in main.values():
        count = int(card.get("count", 1) or 0)
        if count <= 0:
            continue
        for color in produced_colors(card):
            if color in sources:
                sources[color] += count
    return sources


def compute_creature_types(main):
    counts = {}
    for card in main.values():
        type_line = card.get("type_line") or ""
        if not type_line:
            continue
        front = type_line.split(" // ", 1)[0]
        if "Creature" not in front:
            continue
        if "—" in front:
            subtype_text = front.split("—", 1)[1]
        elif " - " in front:
            subtype_text = front.split(" - ", 1)[1]
        else:
            continue
        count = int(card.get("count", 1) or 0)
        if count <= 0:
            continue
        for subtype in subtype_text.split():
            counts[subtype] = counts.get(subtype, 0) + count
    return sorted(counts.items(), key=lambda item: (-item[1], item[0]))


def compute_otag_counts(main, set_code):
    try:
        if not set_code:
            return [], False
        tags_by_name = scryfall_tags.load_tags(set_code)
        tags_by_arena = scryfall_tags.load_arena_tags(set_code)
        if not tags_by_name and not tags_by_arena:
            return [], False
        counts = {}
        for card in main.values():
            name = card.get("name") or ""
            if name in _BASIC_SOURCE_BY_NAME:
                continue
            tags = scryfall_tags.tags_for_card(
                tags_by_name, name, card.get("arena_id"), tags_by_arena
            )
            if not tags:
                continue
            count = int(card.get("count", 1) or 0)
            if count <= 0:
                continue
            for tag in tags:
                if tag in scryfall_tags.OTAG_QUERIES:
                    counts[tag] = counts.get(tag, 0) + count
        return sorted(counts.items(), key=lambda item: (-item[1], item[0])), True
    except Exception as exc:
        logger.debug("deck otag counts unavailable for %r: %s", set_code, exc)
        return [], False


# deck_scorer scales its missing_spells feature against a full draft pod; the
# session keeps no drafted-pool size, so score against a complete 42-pick pool.
_DEFAULT_POOL_SIZE = 42


def score_deck(main, colors, cache=None, pool_size=_DEFAULT_POOL_SIZE):
    """Cheap tier: rerun the holistic scorer on the edited deck.

    Returns None when the scorer is unimportable or the call fails, so callers
    keep the value the suggestion engine returned instead of inventing one.
    """
    scorer = calculate_holistic_score
    if scorer is None:
        return None
    try:
        metrics = MtgDraftMetrics(cache) if cache is not None else None
        result = scorer(
            _expand_copies(main.values()), list(colors or []), pool_size, metrics
        )
    except Exception:
        return None
    if isinstance(result, tuple):
        result = result[0] if result else None
    try:
        return float(result)
    except (TypeError, ValueError):
        return None


def compute_full_stats(main):
    """Simulation tier: the Monte-Carlo stats, or None when the simulator is missing."""
    simulator = simulate_deck
    if simulator is None:
        return None
    try:
        return simulator(_expand_copies(main.values()), iterations=500, seed=0)
    except Exception:
        return None


def record_for(score, record):
    """Record row text: the score estimate, else the record the suggestion ran."""
    estimator = estimate_record
    if estimator is not None and score is not None:
        try:
            estimate = estimator(score)
        except Exception:
            estimate = None
        if estimate:
            return estimate
    return record or None
