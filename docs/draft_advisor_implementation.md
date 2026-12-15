# Implementation Plan: Draft Pick Advisor (Compositional Brain Scoring)

## Overview

Add a Compositional Brain draft pick advisor to the MTGA collection browser,
plugged into the draft tab behind a pre-draft toggle that switches between the
existing 17lands metric ranking and the new advisor method. The existing
17lands path stays intact and fully functional. The advisor is a new standalone
`draft_advisor` package (Phases A–G per the reference spec) plus integration
hooks in `render_pack_html` / `log_consumer`, a persisted mode-toggle route,
and UI changes in `draft.html` and `draft_pack.html`.

## Requirements

- `evaluate_pack(pack_cards, taken_cards, draft_state, baseline) -> list[Recommendation]` sorted descending by contextual score.
- Nine modules: `__init__`, `constants`, `types`, `lane`, `base_score`, `bomb`, `castability`, `composition`, `wheel`, `engine`.
- Card dict assembled from existing `cards` DB rows + `state.ratings` (gihwr_all/iwd/alsa/sample_size).
- Tags source decided in Phase 2; baseline lookup per `set_code` with defaults 54/4.
- Pre-draft mode toggle persisted in `meta` table; POST route mirrors `/draft/metric/set` pattern.
- Mode toggle UI only while IDLE; branch in `render_pack_html`/`log_consumer`; metric path untouched.
- Pytest suite, one test file per phase, synthetic fixtures per plan done-when.
- Phase 5 verification: `pytest` green, `python -c "import src.web.app"` clean, server binds 8000.

## Architecture Changes

- NEW `draft_advisor/__init__.py` — public `evaluate_pack` API.
- NEW `draft_advisor/constants.py` — all magic numbers.
- NEW `draft_advisor/types.py` — `Card`, `DraftState`, `Baseline`, `LaneResult`, `PoolMetrics`, `Recommendation` dataclasses.
- NEW `draft_advisor/lane.py` — Phase A: `identify_main_colors`.
- NEW `draft_advisor/base_score.py` — Phase B: `blended_score`.
- NEW `draft_advisor/bomb.py` — Phase C: `bomb_bonus`.
- NEW `draft_advisor/castability.py` — Phase D: `cast_multiplier`.
- NEW `draft_advisor/composition.py` — Phase E: `needs_multiplier`.
- NEW `draft_advisor/wheel.py` — Phase F: `wheel_chance`.
- NEW `draft_advisor/engine.py` — Phase G: `evaluate_pack`.
- NEW `tests/draft_advisor/test_lane.py`, `test_base_score.py`, `test_bomb.py`, `test_castability.py`, `test_composition.py`, `test_wheel.py`, `test_engine.py`.
- MODIFIED `src/draft/state.py` — add advisor input fields (`cards_per_pick`, `number_of_players`, `pack_size`, `advisor_mode`).
- MODIFIED `src/draft/log_scanner.py` — advisor branch in `render_pack_html` and `log_consumer` pack-event path.
- MODIFIED `src/web/routes/draft.py` — new POST `/draft/advisor/toggle` route; thread `advisor_mode` through `_sidebar_context` and `_rerender_pack`.
- MODIFIED `src/web/templates/draft.html` — mode-toggle UI in IDLE block.
- MODIFIED `src/web/templates/partials/draft_pack.html` — advisor rendering branch (reasoning tooltips, `is_elite` highlights, wheel chance).

## Open Questions to Resolve First (scheduled as steps)

1. **archetype_gihwr availability** — RESOLVED. Fetched from 17lands API once per color pair at draft time (not stored locally).
2. **tags source** — RESOLVED. Scryfall public API `otag:` search operators per set + `cards.keywords` column (verified vs set HOB: 19/35 operators return cards, 16 HTTP 404 = no matches in that set, not invalid operators).
3. **hybrid mana parser** — RESOLVED. `_parse_mana_cost` extracted from `src/web/app.py` into a shared utility module (`src/utils/mana_symbols.py` or equivalent); both `src/web/app.py` and `draft_advisor/castability.py` import from it. No duplication, `draft_advisor` stays dependency-lean (no web-layer import).
4. **cards_per_pick / pack_size / players** — RESOLVED. Derived: `cards_per_pick` = 2 for PickTwoDraft else 1; `number_of_players` = 4 for PickTwoDraft else 8; `pack_size` = `len(pack_cards)` from live log pack event.
5. **baseline table source** — RESOLVED. Computed per set from 17Lands color-ratings dataset (mean + population stdev of unique cards' deck_colors["All Decks"]["gihwr"], deduplicated by card name, rounded to 2 digits). Hardcoded fallback 54.0/4.0 when data missing or zero.

All five questions resolved: tags from Scryfall API otag + cards.keywords; hybrid mana via shared util import; pack_size=len(pack_cards), cards_per_pick=2 for PickTwoDraft else 1, number_of_players=4 for PickTwoDraft else 8; baseline computed per set with hardcoded 54.0/4.0 fallback.

## Tag mapping source & categories (decision log — Q2)

Source: Scryfall public API (`https://api.scryfall.com/cards/search`) using Scryfall's `otag:` search operators against each set. `otag` values are fetched at ingest/runtime per set, not from local bulk cache (local files contain no `oracle_tags` field). `keywords` (kw) clauses come from the existing `cards.keywords` column. Not currently a DB column and not extracted by ingest; derivation approach (ingest column vs `build_card_dict`) is a Phase 2 decision.

| Tag | Rule (any clause matches) |
|-----|---------------------------|
| removal | otag:removal OR otag:board-wipe OR otag:pacifism OR otag:counterspell OR otag:bounce OR otag:edict OR otag:burn |
| combat_trick | otag:combat-trick OR otag:pump-spell |
| enhancement | otag:aura OR otag:equipment OR otag:vehicle |
| fixing_ramp | otag:mana-fixing OR otag:fetchland OR otag:mana-dork OR otag:mana-rock OR otag:treasure OR otag:ramp |
| card_advantage | otag:card-draw OR otag:card-selection OR otag:recursion OR otag:tutor OR otag:cantrip OR kw:investigate OR kw:surveil |
| evasion | otag:evasion OR kw:flying OR kw:menace OR kw:trample |
| mana_sink | otag:mana-sink |
| token_maker | otag:token-generator |
| lifegain | otag:lifegain OR kw:lifelink |
| protection | otag:hexproof-granter OR otag:indestructible-granter OR otag:protection-spell OR otag:blink OR otag:flicker |
| hate | otag:graveyard-hate OR otag:artifact-destruction OR otag:enchantment-destruction |

### Verification note — Scryfall `otag:` operator check (set HOB)

Verified by querying `https://api.scryfall.com/cards/search?q=set:hob otag:<operator>` for all 35 Scryfall `otag:` operators against a single set (`HOB`), with `User-Agent` and `Accept` headers and a 0.15s delay between requests.

| Result | Operators | Meaning |
|--------|-----------|---------|
| Working (cards returned) | 19 of 35 | At least one card in HOB carries this otag |
| HTTP 404 | 16 of 35 | No cards in HOB carry this otag |

HTTP 404 means **"no cards in HOB have this otag"** — not "invalid operator". All 35 operators are valid Scryfall search operators; a 404 for HOB simply means the operator matches no card in that set (it would match cards in other sets).

Working / HTTP 404 breakdown by category:

| Category | Otag operators | Working | HTTP 404 |
|----------|----------------|---------|----------|
| removal | 7 | 5 | 2 |
| combat_trick | 2 | 1 | 1 |
| enhancement | 3 | 3 | 0 |
| fixing_ramp | 6 | 4 | 2 |
| card_advantage | 5 | 3 | 2 |
| evasion | 1 | 1 | 0 |
| mana_sink | 1 | 0 | 1 |
| token_maker | 1 | 1 | 0 |
| lifegain | 1 | 1 | 0 |
| protection | 5 | 0 | 5 |
| hate | 3 | 0 | 3 |
| **Total** | **35** | **19** | **16** |

## Q3 decision log — hybrid mana parser

**Problem:** `draft_advisor/castability.py` needs mana symbol parsing; `_parse_mana_cost` lives in `src/web/app.py` (web layer).

**Decision:** Extract `_parse_mana_cost` from `src/web/app.py` into a shared utility module (`src/utils/mana_symbols.py` or equivalent); both `src/web/app.py` and `draft_advisor/castability.py` import from it.

**Rationale:** Avoids duplicate code; keeps `draft_advisor` from importing the web layer; single canonical implementation.

## Q5 decision log — baseline table

**Problem:** No GIHWR mean/std table exists in the DB; advisor phases A–C need per-set mean/std baselines.

**Decision:** Compute per-set baselines from the 17Lands color-ratings dataset, per set. Each set/dataset gets its own mean/std; there is no cross-set global baseline.

**Methodology:** For each color archetype (including "All Decks") and each win-rate field, iterate over every unique card (deduped by card name), read `deck_colors[color][field]`, skip missing or `0.0` values, then compute `mean = statistics.mean(values)`, `std = statistics.pstdev(values)` (population stdev), `count = len(values)`, rounded to 2 digits (default). The baseline GIHWR mean/std for "All Decks" equals the mean and population stdev of every unique card's `deck_colors["All Decks"]["gihwr"]` in that set's dataset.

**Fallback:** If mean or std is `0.0`, or no data is available, callers substitute hardcoded defaults: mean `54.0`, std `4.0`.

## Implementation Steps

### Phase 1 — draft_advisor package build (modules, constants, types, lane, base_score, bomb, castability, composition, wheel, engine)

1. **Create `draft_advisor/constants.py`** (File: `draft_advisor/constants.py`)
   - Action: Define all magic numbers (global mean/std defaults 54.0/4.0, playable threshold, recency multiplier, arch_weight ramp 0.60→1.30, bomb z thresholds, castability multipliers, composition quotas, wheel coefficients).
   - Why: Single source of truth; avoids magic numbers scattered across modules.
   - Dependencies: None.
   - Risk: Low.

2. **Create `draft_advisor/types.py`** (File: `draft_advisor/types.py`)
   - Action: Define `Card`, `DraftState`, `Baseline`, `LaneResult`, `PoolMetrics`, `Recommendation` dataclasses per reference spec Part 1.
   - Why: Shared input/output contract across all advisor modules.
   - Dependencies: Step 1 (constants).
   - Risk: Low.

3. **Create `draft_advisor/lane.py`** (File: `draft_advisor/lane.py`)
   - Action: Implement `identify_main_colors(taken_cards, baseline) -> LaneResult` — recency-weighted color detection, main colors up to 3, main_archetype from top two.
   - Why: Phase A of reference spec; drives archetype gravity and on-lane castability.
   - Dependencies: Steps 1–2.
   - Risk: Low.

4. **Create `draft_advisor/base_score.py`** (File: `draft_advisor/base_score.py`)
   - Action: Implement `blended_score(card, lane, baseline) -> (score, reasons)` — effective pick, arch_weight ramp, blended_wr, archetype reason emission.
   - Why: Phase B; core scoring before bonuses/multipliers.
   - Dependencies: Steps 1–3.
   - Risk: Low.

5. **Create `draft_advisor/bomb.py`** (File: `draft_advisor/bomb.py`)
   - Action: Implement `bomb_bonus(card, pack_stats) -> (power_bonus, bomb_reasons, is_bomb_candidate, z_score)` — pack mean/std from all pack cards' gihwr.
   - Why: Phase C; power bonus for outlier cards.
   - Dependencies: Steps 1–2.
   - Risk: Low.

6. **Create `draft_advisor/castability.py`** (File: `draft_advisor/castability.py`)
   - Action: Implement `cast_multiplier(card, pack_num, lane_colors, baseline) -> (mult, reasons)` — hybrid parsing fallback to conservative off-color pip treatment.
   - Why: Phase D; off-color penalty and splash bonuses.
   - Dependencies: Steps 1–3.
   - Risk: Medium (hybrid mana parser question).

7. **Create `draft_advisor/composition.py`** (File: `draft_advisor/composition.py`)
   - Action: Implement `needs_multiplier(card, pool_metrics, pack_num) -> (mult, reasons)` — first-match-returns: creature quota, fixing hunger, hard removal, early interaction.
   - Why: Phase E; dynamic needs based on pool state.
   - Dependencies: Steps 1–2.
   - Risk: Low.

8. **Create `draft_advisor/wheel.py`** (File: `draft_advisor/wheel.py`)
   - Action: Implement `wheel_chance(card, alsa, pick_num, draft_state) -> float` — gating on cards_per_pick/players/pick/pack_size; rank dampening.
   - Why: Phase F; UI-only wheel chance display.
   - Dependencies: Steps 1–2.
   - Risk: Low.

9. **Create `draft_advisor/engine.py`** (File: `draft_advisor/engine.py`)
   - Action: Implement `evaluate_pack(pack_cards, taken_cards, draft_state, baseline) -> list[Recommendation]` — orchestrates A–F, final score formula, basic land → 0, is_elite, sorting desc.
   - Why: Phase G; single public entry point consumed by integration.
   - Dependencies: Steps 3–8.
   - Risk: Low.

10. **Create `draft_advisor/__init__.py`** (File: `draft_advisor/__init__.py`)
    - Action: Export `evaluate_pack` and key types as public API.
    - Why: Clean public surface; integration imports from package root.
    - Dependencies: Step 9.
    - Risk: Low.

Done-when Phase 1: `pytest tests/draft_advisor/` exits 0 with all seven test files passing (each has synthetic fixtures).

### Phase 2 — Card-dict assembly from existing DB rows + state.ratings

11. **Add advisor input fields to DraftState** (File: `src/draft/state.py`)
    - Action: Add `cards_per_pick: int = 1`, `number_of_players: int = 8`, `pack_size: int = 14`, `advisor_mode: bool = False` fields to `DraftState`.
    - Why: Engine needs draft_state inputs for effective pick and wheel gating; `advisor_mode` gates the toggle.
    - Dependencies: None.
    - Risk: Low.

12. **Resolve open questions** (Files: `docs/draft_advisor_implementation.md` decision log)
    - Action: Document decisions: tags source = derived from `type_line`/`keywords` (removal if type_line contains relevant keywords; fixing_ramp if land with non-basic or ramp keywords); hybrid mana = conservative (every non-lane color symbol = off-color pip); pack_size = 14 default; cards_per_pick = 1 default; baseline = hardcoded 54/4 with optional per-set table later.
    - Why: Closes open questions so Phases 2–3 have concrete sources.
    - Dependencies: Phase 1 complete.
    - Risk: Low (assumptions documented; revisable).

13. **Build card-dict assembly helper** (File: `draft_advisor/engine.py` or new `draft_advisor/card_source.py`)
    - Action: Write `build_card_dict(arena_id, card_row, rating_entry) -> Card` — maps `cards` table fields (name, mana_cost, cmc, type_line, colors) + `state.ratings`/`ratings_all` fields (ever_drawn_win_rate→gihwr_all, iwd, avg_seen→alsa, sample_size) to `Card` dataclass. `is_land` derived from `types`.
    - Why: Adapter between existing DB row shape and advisor `Card` input contract.
    - Dependencies: Steps 11–12.
    - Risk: Low.

Done-when Phase 2: `pytest tests/draft_advisor/test_engine.py` passes with fixtures built from real DB-row-shaped dicts; helper handles missing rating fields gracefully (defaults).

### Phase 3 — Pre-draft mode toggle + integration branch

14. **Persist advisor_mode in meta table** (File: `src/web/routes/draft.py`)
    - Action: On toggle, `INSERT OR REPLACE INTO meta (key,value) VALUES ('draft_advisor_mode', '1'|'0')`; on app startup read `draft_advisor_mode` into `app.state.draft_advisor_mode`.
    - Why: Pre-draft preference persists across restarts, mirroring `draft_metric` persistence.
    - Dependencies: Step 11 (`advisor_mode` field).
    - Risk: Low.

15. **Add POST `/draft/advisor/toggle` route** (File: `src/web/routes/draft.py`)
    - Action: Mirror `/draft/metric/set` pattern — validate form value, set `app.state.draft_advisor_mode`, persist to meta, `_rerender_pack`, return sidebar partial.
    - Why: User-facing toggle between 17lands metric and advisor ranking.
    - Dependencies: Step 14.
    - Risk: Low.

16. **Thread advisor_mode through context helpers** (File: `src/web/routes/draft.py`)
    - Action: Add `advisor_mode` to `_sidebar_context` and the `draft_page` context dict.
    - Why: Template needs to know active mode to render toggle state and advisor branch.
    - Dependencies: Step 15.
    - Risk: Low.

17. **Add advisor branch in render_pack_html** (File: `src/draft/log_scanner.py`)
    - Action: When `app.state.draft_advisor_mode` is True, call `evaluate_pack` with card dicts built from DB rows + ratings, sort `cards` by `contextual_score`, pass `recommendations` (with reasoning, is_elite, wheel) to template; when False, keep existing metric sort/top_picks path untouched.
    - Why: Server-side pack render switches ranking method without touching the metric path.
    - Dependencies: Steps 11–13, 15.
    - Risk: Medium (must keep metric path identical).

18. **Add advisor branch in log_consumer pack-event path** (File: `src/draft/log_scanner.py`)
    - Action: After ratings fetch / state change, if advisor mode active, ensure `evaluate_pack` runs on pack re-render (via `render_pack_html` branch); no change to SSE envelope.
    - Why: Pack events push advisor-ranked HTML when mode is on.
    - Dependencies: Step 17.
    - Risk: Low.

19. **Add mode-toggle UI in IDLE block** (File: `src/web/templates/draft.html`)
    - Action: In the `{% if phase == "IDLE" ... %}` block, add a toggle (advisor vs 17lands metric) with current state reflected; POST to `/draft/advisor/toggle` via htmx or form.
    - Why: Pre-draft toggle before draft starts; UI only while IDLE per spec.
    - Dependencies: Steps 15–16.
    - Risk: Low.

20. **Add advisor rendering branch in draft_pack.html** (File: `src/web/templates/partials/draft_pack.html`)
    - Action: When `advisor_mode` and `recommendations` present, render reasoning tooltips, `is_elite` highlights, wheel chance per card; fall back to existing metric display otherwise.
    - Why: User-facing advisor output in the card grid.
    - Dependencies: Step 17.
    - Risk: Low.

Done-when Phase 3: `pytest` green; `python -c "import src.web.app"` clean; manual smoke: toggle persists in meta, pack HTML contains advisor reasoning when mode on, metric display unchanged when off.

### Phase 4 — Pytest suite for all phases

21. **Create `tests/draft_advisor/test_lane.py`** (File: `tests/draft_advisor/test_lane.py`)
    - Action: Synthetic fixtures: small pool returns non-empty main_colors; large pool (≥15 cards, >5 colored non-lands) returns exactly `["G", "W"]` with archetype `"GW"`.
    - Done-when: `pytest tests/draft_advisor/test_lane.py` exits 0.
    - Risk: Low.

22. **Create `tests/draft_advisor/test_base_score.py`** (File: `tests/draft_advisor/test_base_score.py`)
    - Action: arch_weight ramps 0.60→1.30 across picks 1→15; samples < 10 falls back to global with no archetype reason.
    - Done-when: `pytest tests/draft_advisor/test_base_score.py` exits 0.
    - Risk: Low.

23. **Create `tests/draft_advisor/test_bomb.py`** (File: `tests/draft_advisor/test_bomb.py`)
    - Action: z_score=2.0, iwd=5.0 → power_bonus=23.0, bomb candidate True.
    - Done-when: `pytest tests/draft_advisor/test_bomb.py` exits 0.
    - Risk: Low.

24. **Create `tests/draft_advisor/test_castability.py`** (File: `tests/draft_advisor/test_castability.py`)
    - Action: pack 1 → 1.0; on-lane → 1.0; double-pip <2 fixing → 0.01; off-color bomb splash pack 2 z=2.0 fixing=3 → 0.45 "Bomb Splash".
    - Done-when: `pytest tests/draft_advisor/test_castability.py` exits 0.
    - Risk: Low.

25. **Create `tests/draft_advisor/test_composition.py`** (File: `tests/draft_advisor/test_composition.py`)
    - Action: All four first-match branches plus default 1.0 tested.
    - Done-when: `pytest tests/draft_advisor/test_composition.py` exits 0.
    - Risk: Low.

26. **Create `tests/draft_advisor/test_wheel.py`** (File: `tests/draft_advisor/test_wheel.py`)
    - Action: Valid pick returns nonzero; pick 9 → 0.0; cards_per_pick=2 → 0.0.
    - Done-when: `pytest tests/draft_advisor/test_wheel.py` exits 0.
    - Risk: Low.

27. **Create `tests/draft_advisor/test_engine.py`** (File: `tests/draft_advisor/test_engine.py`)
    - Action: On-lane bomb ranks first; basic land scores 0 with "Basic Land (Skip)"; full pipeline end-to-end.
    - Done-when: `pytest tests/draft_advisor/test_engine.py` exits 0.
    - Risk: Low.

Done-when Phase 4: `pytest tests/draft_advisor/` exits 0; overall `pytest` green.

### Phase 5 — Verification

28. **Run full test suite** (Command: `pytest`)
    - Action: All tests pass; no regressions in existing draft tests.
    - Dependencies: Phases 1–4.
    - Risk: Low.

29. **Import smoke test** (Command: `python -c "import src.web.app"`)
    - Action: Clean import with no syntax/import errors.
    - Dependencies: Phase 3.
    - Risk: Low.

30. **Server start smoke** (Command: `./run.sh` or `python -m uvicorn src.web.app:app --host 0.0.0.0 --port 8000`; verify binds 8000 and responds)
    - Action: Server starts, `/draft` page loads, SSE stream connects.
    - Dependencies: Phase 3.
    - Risk: Low.

Done-when Phase 5: All three mechanical commands exit 0 / succeed.

## Testing Strategy

- Unit tests: `tests/draft_advisor/test_*.py` — one per phase, synthetic fixtures per plan done-when criteria.
- Integration tests: card-dict assembly from real DB-row-shaped dicts; `render_pack_html` advisor branch vs metric branch parity.
- E2E tests: not required for this plan (manual server smoke in Phase 5).

## Risks & Mitigations

- **Risk**: Metric path accidentally altered by advisor branch.
  - Mitigation: Advisor branch gated entirely on `app.state.draft_advisor_mode`; existing `metric_values`/`top_picks` path unchanged when False.
- **Risk**: Missing rating fields (iwd, alsa, sample_size) crash advisor scoring.
  - Mitigation: `build_card_dict` uses `.get()` with safe defaults (0.0 for floats, 0 for ints, `[]` for lists).
- **Risk**: Hybrid mana parser unavailable.
  - Mitigation: Conservative fallback — every non-lane color symbol treated as off-color pip; documented in Phase 2 decision log.
- **Risk**: Archetype stats unavailable.
  - Mitigation: Phase B falls back to global-only scoring; documented assumption.

## Success Criteria

- [ ] `pytest tests/draft_advisor/` exits 0 (all 7 phase test files).
- [ ] `pytest` (full suite) green.
- [ ] `python -c "import src.web.app"` clean.
- [ ] Server binds port 8000 and `/draft` loads.
- [ ] Advisor toggle persists in `meta` table.
- [ ] Advisor mode renders reasoning tooltips / is_elite / wheel chance; metric mode unchanged.
- [ ] Existing 17lands metric ranking fully functional when advisor mode off.
