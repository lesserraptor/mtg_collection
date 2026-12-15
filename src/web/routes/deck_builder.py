from __future__ import annotations

import asyncio
import json
import logging
import re
from typing import NamedTuple

from fastapi import APIRouter, HTTPException, Path, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from starlette.responses import RedirectResponse

from src.db.decks import (
    create_deck_from_cards,
    export_deck_to_arena,
    get_deck,
    import_deck,
    resolve_card_name,
)
from src.db.schema import DB_PATH
from src.draft.deck_builder_adapter import (
    _card_gihwr,
    apply_auto_lands,
    build_variant,
    compute_creature_types,
    compute_curve_split,
    compute_deck_stats,
    compute_full_stats,
    compute_mana_sources,
    compute_otag_counts,
    has_auto_lands,
    record_for,
    score_deck,
    suggest_decks,
)
from src.draft.deck_edit_state import (
    BASIC_NAMES,
    DeckBuilderSession,
    adjust_basic_count,
    is_basic,
    land_budget,
    move_one,
    needs_rebuild,
    pool_signature,
    set_basic_count,
)
from src.draft.seventeenlands_cache import SeventeenLandsCache
from src.draft.state import DraftState
from src.web.routes.decks import _TYPE_LABELS, _TYPE_ORDER, _type_group

router = APIRouter()
logger = logging.getLogger(__name__)

_MOVE_DIRECTIONS = ("to-side", "to-main")
_BASIC_COLORS = tuple(BASIC_NAMES)
_TYPE_GROUP_ORDER = (*_TYPE_ORDER, "Other")
_PANEL_TEMPLATE = "partials/deck_panel.html"
_DECK_NAME_NOISE = re.compile(r"\[Est:[^\]]*\]|\(Power:[^)]*\)|🛡️")


def _register_template_globals(templates) -> None:
    # Tests build their own Jinja2Templates; the panel needs the mana helper.
    from src.web.app import _mana_symbols_html

    templates.env.globals.setdefault("mana_symbols_html", _mana_symbols_html)


def _card_type_group(card) -> str:
    type_line = card.get("type_line")
    if type_line:
        return _type_group(type_line)
    return _type_group(" ".join(card.get("types") or []))


def _group_rows(
    rows: list[dict], dec_direction: str = "to-side", inc_direction: str = "to-main"
) -> list[dict]:
    buckets: dict[str, list[dict]] = {}
    for card in rows:
        buckets.setdefault(_card_type_group(card), []).append(card)
    groups = []
    for key in _TYPE_GROUP_ORDER:
        cards = buckets.get(key)
        if not cards:
            continue
        groups.append({
            "label": _TYPE_LABELS.get(key, key),
            "count": sum(int(card.get("count", 1) or 0) for card in cards),
            "rows": cards,
            "dec_direction": dec_direction,
            "inc_direction": inc_direction,
        })
    return groups


def _basic_arena_id(session: DeckBuilderSession, db, card):
    arena_id = card.get("arena_id")
    if arena_id or db is None or not is_basic(card):
        return arena_id
    memo = getattr(session, "arena_ids", None)
    if memo is None:
        memo = {}
        session.arena_ids = memo
    name = card.get("name") or ""
    if name not in memo:
        try:
            memo[name] = resolve_card_name(db, name)
        except Exception:
            logger.exception("deck_builder: could not resolve arena_id for %s", name)
            memo[name] = None
    return memo[name]


def _row_view(session: DeckBuilderSession, db, card, other_counts=None) -> dict:
    arena_id = _basic_arena_id(session, db, card)
    view = {**card}
    if arena_id != card.get("arena_id"):
        view["arena_id"] = arena_id
    view["gihwr"] = _card_gihwr(view, view.get("deck_colors"))
    view["can_inc"] = bool((other_counts or {}).get(view.get("name") or ""))
    return view


def _deck_name(label) -> str:
    name = " ".join(_DECK_NAME_NOISE.sub(" ", label or "").split())
    return name or "Untitled"


def _make_cache(app) -> SeventeenLandsCache:
    db_path = getattr(app.state, "db_path", None)
    if not db_path:
        db_path = getattr(getattr(app.state, "db", None), "db", None)
    if not db_path:
        db_path = DB_PATH
    return SeventeenLandsCache(db_path)


def _state_format(state: DraftState) -> str:
    return getattr(state, "format", "") or "PremierDraft"


def _session_context(state: DraftState) -> tuple[str, str]:
    return (getattr(state, "set_code", "") or "", _state_format(state))


def _persist_session(app, session: DeckBuilderSession) -> None:
    db = getattr(app.state, "db", None)
    if db is None:
        return
    try:
        db.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
            (
                "deck_builder_session",
                json.dumps(session.to_dict(), separators=(",", ":"), ensure_ascii=False),
            ),
        )
        db.commit()
    except Exception:
        logger.exception("deck_builder: could not persist session")


def _restore_session(app) -> DeckBuilderSession | None:
    db = getattr(app.state, "db", None)
    if db is None:
        return None
    try:
        row = db.execute(
            "SELECT value FROM meta WHERE key=?", ("deck_builder_session",)
        ).fetchone()
        if not row or not row[0]:
            return None
        return DeckBuilderSession.from_dict(json.loads(row[0]))
    except Exception:
        logger.exception("deck_builder: could not restore session")
        return None


def _has_session(app) -> bool:
    session = getattr(app.state, "deck_builder", None)
    if session is None:
        session = _restore_session(app)
    return session is not None and bool(session.variants)


def _variant_record(active, stats):
    if active is None or active.label == "Fallback Deck":
        return None
    if (stats or {}).get("total", 0) < 40:
        return None
    return record_for(active.score, active.record)


def _panel_context(
    session: DeckBuilderSession,
    event_type="PremierDraft",
    edits_discarded=False,
    db=None,
    cleared=False,
    pool_has_cards=False,
) -> dict:
    active = session.variants.get(session.active_id) if session.active_id else None
    stats = compute_deck_stats(active.main) if active is not None else None
    curve_split = compute_curve_split(active.main) if active is not None else None
    otag_counts, otag_available = [], False
    creature_types = []
    mana_sources = {key: 0 for key in ("W", "U", "B", "R", "G", "C")}
    deck_set_code = ""
    rows: list[dict] = []
    groups: list[dict] = []
    preview_arena_id = None
    budget = None
    basic_counts = {color: 0 for color in _BASIC_COLORS}
    if active is not None:
        deck_set_code = session.context[0] if session.context else ""
        otag_counts, otag_available = compute_otag_counts(active.main, deck_set_code)
        creature_types = compute_creature_types(active.main)
        mana_sources = compute_mana_sources(active.main)
        score = score_deck(active.main, active.colors, session.cache)
        if score is not None:
            active.score = score
        main_counts = {
            name: int(card.get("count", 1) or 0) for name, card in active.main.items()
        }
        side_counts = {
            name: int(card.get("count", 1) or 0) for name, card in active.side.items()
        }
        rows = [
            _row_view(session, db, card, side_counts)
            for card in sorted(
                active.main.values(),
                key=lambda card: (card.get("cmc") or 0, card.get("name") or ""),
            )
        ]
        groups = _group_rows(rows, "to-side", "to-main")
        side_rows = [
            _row_view(session, db, card, main_counts)
            for card in sorted(
                active.side.values(),
                key=lambda card: (card.get("cmc") or 0, card.get("name") or ""),
            )
        ]
        groups.append({
            "label": "Sideboard",
            "count": sum(int(card.get("count", 1) or 0) for card in side_rows),
            "rows": side_rows,
            "dec_direction": "to-main",
            "inc_direction": "to-side",
        })
        preview_arena_id = next(
            (card.get("arena_id") for card in rows if card.get("arena_id")), None
        )
        budget = land_budget(active.main)
        for card in active.main.values():
            if not is_basic(card):
                continue
            for color in _BASIC_COLORS:
                if color in (card.get("colors") or []) or card.get("name") == BASIC_NAMES[color]:
                    basic_counts[color] += int(card.get("count", 1) or 0)
    return {
        "session": session,
        "active": active,
        "variants": list(session.variants.values()),
        "rows": rows,
        "groups": groups,
        "preview_arena_id": preview_arena_id,
        "stats": stats,
        "curve_split": curve_split,
        "otag_counts": otag_counts,
        "otag_available": otag_available,
        "creature_types": creature_types,
        "mana_sources": mana_sources,
        "set_code": deck_set_code,
        "record": _variant_record(active, stats),
        "land_budget": budget,
        "basic_counts": basic_counts,
        "auto_lands_available": has_auto_lands(),
        "event_type": event_type,
        "edits_discarded": edits_discarded,
        "engine_failed": bool(getattr(session, "engine_failed", False)),
        "cleared": cleared,
        "pool_has_cards": pool_has_cards,
    }


def _warm_full_stats(variant) -> None:
    if variant is not None and variant.full_stats is None:
        stats = compute_full_stats(variant.main)
        if stats is not None:
            variant.full_stats = stats


class SessionResult(NamedTuple):
    session: DeckBuilderSession
    rebuilt: bool
    edits_discarded: bool


def _ensure_session(
    app, taken_pool, event_type, simulate=True, context=()
) -> SessionResult:
    session = getattr(app.state, "deck_builder", None)
    if session is None:
        session = _restore_session(app)
    had_session = session is not None
    if not taken_pool and session is not None and session.variants:
        if session.cache is None:
            session.cache = _make_cache(app)
        app.state.deck_builder = session
        return SessionResult(session, rebuilt=False, edits_discarded=False)
    if session is not None and not needs_rebuild(session, taken_pool, context):
        if session.cache is None:
            session.cache = _make_cache(app)
        app.state.deck_builder = session
        return SessionResult(session, rebuilt=False, edits_discarded=False)
    cache = (
        session.cache
        if session is not None and session.cache is not None
        else _make_cache(app)
    )
    if simulate:
        results = suggest_decks(taken_pool, cache, event_type=event_type)
    else:
        results = suggest_decks(
            taken_pool, cache, event_type=event_type, simulate=False
        )
    stats = getattr(results, "stats", ())
    variants = {}
    for index, result in enumerate(results):
        variant_id = f"v{index}"
        variant_stats = stats[index] if index < len(stats) else None
        variants[variant_id] = build_variant(result, variant_id, variant_stats)
    session = DeckBuilderSession(
        pool_signature=pool_signature(taken_pool),
        variants=variants,
        active_id=next(iter(variants), None),
        cache=cache,
        context=tuple(context),
        engine_failed=bool(getattr(results, "engine_failed", False)),
    )
    app.state.deck_builder = session
    return SessionResult(session, rebuilt=True, edits_discarded=had_session)


def _active_variant(session: DeckBuilderSession, variant_id):
    if variant_id and variant_id in session.variants:
        session.active_id = variant_id
    return session.variants.get(session.active_id) if session.active_id else None


def _render_panel(
    request: Request,
    session: DeckBuilderSession,
    event_type,
    edits_discarded=False,
    cleared=False,
    pool_has_cards=False,
):
    templates = request.app.state.templates
    _register_template_globals(templates)
    db = getattr(request.app.state, "db", None)
    return templates.TemplateResponse(
        request,
        _PANEL_TEMPLATE,
        _panel_context(session, event_type, edits_discarded, db, cleared, pool_has_cards),
    )


async def _event_type(request: Request) -> str:
    state = getattr(request.app.state, "draft_state", None)
    fallback = _state_format(state) if state is not None else "PremierDraft"
    if request.headers.get("HX-Request"):
        form = await request.form()
        return form.get("event_type") or fallback
    try:
        body = await request.json()
    except Exception:
        return fallback
    return body.get("event_type") or fallback


@router.get("/deck-builder", response_class=HTMLResponse)
async def deck_builder_page(request: Request):
    templates = request.app.state.templates
    state: DraftState = request.app.state.draft_state
    context = {
        "pool": state.taken_pool,
        "has_session": _has_session(request.app),
        "mode": "deck_builder",
        "event_type": _state_format(state),
    }
    return templates.TemplateResponse(request, "deck_builder.html", context)


@router.post("/deck-builder/suggest")
async def deck_builder_suggest(request: Request):
    event_type = await _event_type(request)
    state: DraftState = request.app.state.draft_state
    if request.headers.get("HX-Request"):
        result = await asyncio.to_thread(
            _ensure_session,
            request.app,
            state.taken_pool,
            event_type,
            True,
            _session_context(state),
        )
        if result.rebuilt:
            await asyncio.to_thread(_persist_session, request.app, result.session)
        for variant in result.session.variants.values():
            await asyncio.to_thread(_warm_full_stats, variant)
        return _render_panel(
            request, result.session, event_type, result.edits_discarded
        )
    cache = _make_cache(request.app)
    variants = suggest_decks(state.taken_pool, cache, event_type=event_type)
    return JSONResponse({"variants": variants})


@router.post("/deck-builder/view", response_class=HTMLResponse)
async def deck_builder_view(request: Request):
    form = await request.form()
    state: DraftState = request.app.state.draft_state
    event_type = form.get("event_type") or _state_format(state)

    result = await asyncio.to_thread(
        _ensure_session,
        request.app,
        state.taken_pool,
        event_type,
        False,
        _session_context(state),
    )
    session = result.session
    variant = form.get("variant")
    if variant and variant in session.variants:
        session.active_id = variant

    active = session.variants.get(session.active_id) if session.active_id else None
    await asyncio.to_thread(_warm_full_stats, active)
    await asyncio.to_thread(_persist_session, request.app, session)

    return _render_panel(request, session, event_type, result.edits_discarded)


@router.post("/deck-builder/move", response_class=HTMLResponse)
async def deck_builder_move(request: Request):
    form = await request.form()
    state: DraftState = request.app.state.draft_state
    event_type = form.get("event_type") or _state_format(state)

    result = await asyncio.to_thread(
        _ensure_session,
        request.app,
        state.taken_pool,
        event_type,
        False,
        _session_context(state),
    )
    session = result.session
    active = _active_variant(session, form.get("variant"))
    direction = form.get("direction")
    if active is not None and direction in _MOVE_DIRECTIONS:
        active.main, active.side = move_one(
            active.main, active.side, form.get("card"), direction
        )
    await asyncio.to_thread(_persist_session, request.app, session)
    return _render_panel(request, session, event_type, result.edits_discarded)


@router.post("/deck-builder/lands", response_class=HTMLResponse)
async def deck_builder_lands(request: Request):
    form = await request.form()
    state: DraftState = request.app.state.draft_state
    event_type = form.get("event_type") or _state_format(state)

    result = await asyncio.to_thread(
        _ensure_session,
        request.app,
        state.taken_pool,
        event_type,
        False,
        _session_context(state),
    )
    session = result.session
    active = _active_variant(session, form.get("variant"))
    if active is not None:
        action = form.get("action")
        color = form.get("color")
        if action == "auto":
            applied = apply_auto_lands(active.main, active.side, active.colors)
            if applied is not None:
                active.main, active.side = applied
        elif color in _BASIC_COLORS and action == "delta":
            try:
                by = int(form.get("by") or 0)
            except ValueError:
                by = 0
            active.main = adjust_basic_count(active.main, color, by)
        elif color in _BASIC_COLORS and action == "set":
            try:
                count = int((form.get("count") or "").strip())
            except (TypeError, ValueError):
                count = None
            if count is not None:
                active.main = set_basic_count(active.main, color, count)
    await asyncio.to_thread(_persist_session, request.app, session)
    return _render_panel(request, session, event_type, result.edits_discarded)


@router.post("/deck-builder/clear", response_class=HTMLResponse)
async def deck_builder_clear(request: Request):
    form = await request.form()
    state: DraftState = request.app.state.draft_state
    event_type = form.get("event_type") or _state_format(state)
    request.app.state.deck_builder = None
    db = getattr(request.app.state, "db", None)
    if db is not None:
        try:
            db.execute("DELETE FROM meta WHERE key=?", ("deck_builder_session",))
            db.commit()
        except Exception:
            logger.exception("deck_builder: could not delete persisted session")
    empty = DeckBuilderSession(pool_signature=(), variants={}, active_id=None)
    return _render_panel(
        request, empty, event_type, cleared=True, pool_has_cards=bool(state.taken_pool)
    )


@router.get("/deck-builder/export/{deck_id}", response_class=PlainTextResponse)
async def deck_builder_export(request: Request, deck_id: int = Path(...)):
    db = request.app.state.db
    deck = get_deck(db, deck_id)
    if deck is None:
        raise HTTPException(status_code=404, detail=f"Deck {deck_id} not found")
    arena_text = export_deck_to_arena(db, deck_id)
    return PlainTextResponse(content=arena_text)


@router.post("/deck-builder/save")
async def deck_builder_save(request: Request):
    db = request.app.state.db
    form = await request.form()

    deck_id = form.get("deck_id")
    if deck_id:
        try:
            deck_id = int(deck_id)
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="invalid deck_id")
        deck = get_deck(db, deck_id)
        if deck is None:
            raise HTTPException(status_code=404, detail=f"Deck {deck_id} not found")
        arena_text = export_deck_to_arena(db, deck_id)
        import_deck(db, text=arena_text, is_potential=False, is_saved=True)
        return RedirectResponse(url="/decks", status_code=303)

    state: DraftState = request.app.state.draft_state
    event_type = form.get("event_type") or _state_format(state)
    result = await asyncio.to_thread(
        _ensure_session,
        request.app,
        state.taken_pool,
        event_type,
        False,
        _session_context(state),
    )
    session = result.session
    variant = session.variants.get(form.get("variant"))
    if variant is None:
        raise HTTPException(status_code=400, detail="No deck variant to save")
    cards = {
        name: int(card.get("count", 1) or 0) for name, card in variant.main.items()
    }
    if sum(cards.values()) < 40:
        raise HTTPException(
            status_code=400, detail="limited decks must be at least 40 cards"
        )
    side = {
        name: int(card.get("count", 1) or 0) for name, card in variant.side.items()
    }
    create_deck_from_cards(
        db, cards, _deck_name(variant.label),
        is_saved=1, is_potential=0, side=side,
    )
    return RedirectResponse(url="/decks?saved=1", status_code=303)
