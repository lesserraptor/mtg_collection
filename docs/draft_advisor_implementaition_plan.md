# Implementation Plan: MTGA Arena Draft Advisor (for your Python project)

**Goal:** Add a draft pick advisor that scores every card in the current pack independently and returns sorted `Recommendation` objects — the "Compositional Brain" scoring from the reference project (v5.5 / 4.33), standalone in Python.

**Your existing pieces (assumed working):**
- `Player.log` listener that detects draft state and pack events
- UI that displays current pack picks
- Card metrics annotation (gihwr, iwd, alsa, sample_size, per-archetype win rates, colors, cmc, mana_cost, types, tags)

**Explicitly out of scope:** Deck building, sealed, auto-lands, Monte Carlo, pick-order history, UI changes beyond consuming `Recommendation` output.

---

## Part 1 — Data model / input contract

### Card dict (per card in pack or pool)

| Field | Type | Required | Notes |
|---|---|---|---|
| `name` | str | Yes | Primary key |
| `colors` | list[str] | Yes | e.g. `["U", "B"]`, `[]` for colorless |
| `cmc` | float | Yes | Converted mana cost |
| `mana_cost` | str | Yes | Raw string for hybrid parsing |
| `types` | list[str] | Yes | e.g. `["Creature"]`, `["Land"]` |
| `tags` | list[str] | Yes | e.g. `["removal", "fixing_ramp"]` |
| `gihwr_all` | float | Yes | Global "All Decks" win rate |
| `iwd` | float | Yes | Improvement When Drawn |
| `alsa` | float | Yes | Average Last Seen At (wheel input) |
| `sample_size` | int | Yes | Sample size behind gihwr |
| `archetype_gihwr` | dict[str, float] | No | keyed by pair, e.g. `{"UB": 62.0}` |
| `archetype_samples` | dict[str, int] | No | sample sizes per archetype |
| `is_land` | bool | Yes | derived from `types` |

### Draft state

| Field | Type | Notes |
|---|---|---|
| `pick_number` | int | 1-based within pack |
| `pack_number` | int | 1, 2, or 3 |
| `cards_per_pick` | int | usually 1; wheel = 0 if != 1 |
| `number_of_players` | int | usually 8; wheel = 0 if != 8 |
| `pack_size` | int | usually 14/15; wheel = 0 if < 9 |
| `set_code` | str | for baseline lookup |

### Format baseline (by set_code)

| Field | Default |
|---|---|
| `global_mean_gihwr` | 54.0 |
| `global_std_gihwr` | 4.0 |

---

## Part 2 — Module layout

```
draft_advisor/
  __init__.py          # public API: evaluate_pack(...) -> list[Recommendation]
  constants.py         # all magic numbers
  types.py             # Card, DraftState, Baseline, LaneResult, PoolMetrics, Recommendation dataclasses
  lane.py              # Phase A: identify_main_colors
  base_score.py        # Phase B: blended_score
  bomb.py              # Phase C: bomb_bonus
  castability.py       # Phase D: cast_multiplier
  composition.py       # Phase E: needs_multiplier
  wheel.py             # Phase F: wheel_chance
  engine.py            # Phase G: evaluate_pack (orchestrates A–F)
```

---

## Part 3 — Phase-by-phase build order

Each phase is testable in isolation with synthetic fixtures.

### Phase A — Data models + lane detection
**Module:** `draft_advisor/lane.py`, `draft_advisor/types.py`, `draft_advisor/constants.py`

**What it does:** From your taken pool, detects your leading color(s) and main archetype.

**Algorithm:**
1. Weight each non-land taken card's colors by **recency** (recent picks count up to ~3× early picks) and by how far above/below format average its win rate is.
2. `playable_threshold = global_mean - global_std`
3. `base_points = max(0.2, 1.0 + 2.0 * ((gihwr - mean) / std))`
4. `recency_mult = 1.0 + 2.0 * (idx / max(1, pool_size))`
5. With a large enough pool (≥15 cards, >5 colored non-lands): top two colors by count form the leader set; any color in the leader set or with count ≥ 15% of total colored cards becomes a main color.
6. Small pool: any color with weight ≥ 2.5 qualifies.
7. Up to 3 main colors; top two joined = `main_archetype` (e.g. `"UB"`), else `"All Decks"`.

**Output:** `LaneResult(main_colors, color_counts, color_weights, main_archetype)`

**Done-when:** `pytest` passes; small pool returns non-empty `main_colors`; large pool returns exactly `["G", "W"]` with archetype `"GW"`.

---

### Phase B — Blended base score + archetype gravity
**Module:** `draft_advisor/base_score.py`

**Formula per card:**
- `effective_pick = (pick_number - 1) * max(1, cards_per_pick) + 1` (Pick-Two: pick N counts as pick 2N-1)
- `arch_weight = 0.60 + (min(effective_pick, 15) / 15) * 0.70` → ramps 0.60 at pick 1 to 1.30 at pick 15
- `blended_wr = global_wr * (1 - arch_weight) + archetype_pair_wr * arch_weight`
  - Pair rate only counts if samples ≥ 10; else fall back to global
- `score = 50 + ((blended_wr - mean) / std) * 15` (50 at format mean, 15 points per SD)
- If archetype weighting moves score by ≥ 5 points: emit `"Better in UB (+6.2)"` or `"Worse in UB (-5.4)"`

**Done-when:** Weight 0.60 → 1.30 across picks 1→15; samples < 10 falls back to global with no archetype reason; synthetic test passes.

---

### Phase C — Bomb detection & power bonus
**Module:** `draft_advisor/bomb.py`

**Algorithm:**
- `z_score = (card_gihwr - pack_mean) / pack_std` (pack stats from all pack cards' global gihwr)
- `iwd_mult = 1.15` if `iwd > 4.5 and z_score > 1.0`, else `1.0`
- `power_bonus = max(0, z_score * 10 * iwd_mult)` if `z_score > 0.5`, else `0`
- `is_bomb_candidate = z_score >= 1.5 and iwd > 4.5`
- Reason: `"TRUE BOMB (High IWD)"`

**Done-when:** z_score=2.0, iwd=5.0 → power_bonus=23.0, bomb candidate True.

---

### Phase D — Castability multiplier
**Module:** `draft_advisor/castability.py`

**Algorithm:**
- Pack 1: no off-color penalty → `1.0`
- Pack 2+: parse mana symbols; a symbol is payable by lane if any of its colors is in your top-2 lane colors (hybrid `{W/U}` payable if W or U in lane)
- On-lane → `1.0`
- Off-color:
  - Double off-color pip + <2 fixing → `0.01` ("Uncastable (Double Pip)")
  - Bomb (z ≥ 1.5) or premium removal (removal tag + z ≥ 1.0), 1 off-color pip, enough fixing (3 in Pack 2, 4 in Pack 3) → `0.45` / `0.35` ("Bomb Splash" / "Premium Removal Splash")
  - 2 off-color pips + cmc ≥ 5 + bomb + ≥4 fixing → `0.30` ("Greedy Bomb Splash")
  - 1 off-color pip + specific fixing → `0.30` ("Splashable")
  - Else → `0.05` (Pack 2) / `0.01` (Pack 3) ("Off-Color")

**Done-when:** pack 1 → 1.0; on-lane → 1.0; double-pip <2 fixing → 0.01; off-color bomb splash pack 2 z=2.0 fixing=3 → 0.45 "Bomb Splash".

---

### Phase E — Composition & dynamic needs multipliers
**Module:** `draft_advisor/composition.py`

**First-match-returns order (Pack 2+):**
1. **Creature quota:** if projected final creatures < 13 → creatures get `1.25x` ("Critical: Needs Creatures"). Projection = `creature_count * (45 / pool_size)`.
2. **Fixing hunger:** if off-color playables > fixing tools → fixing cards get `1.4x` ("Critical: Needs Fixing").
3. **Hard removal:** if < 3 removal entering Pack 2 → removal gets `1.3x` ("Critical: Needs Removal").
4. **Early interaction:** if projected early plays < 7 → early plays get up to `1.5x` ("Critical: Needs 2-Drops"); Pack 1 gets milder `1.1x` ("Curve Foundation").

**Done-when:** all four branches plus default `1.0` tested.

---

### Phase F — Wheel chance
**Module:** `draft_advisor/wheel.py`

**Algorithm:** From `alsa` + rank in pack using per-pick polynomial coefficients.
- `0.0` if cards_per_pick ≠ 1, players ≠ 8, pick ≥ 9, or pack_size < 9
- `0.0` if alsa ≤ pick_number
- Rank dampening: rank 0 → ×0.10; rank ≤ 2 → ×0.40
- **Shown in UI only; not used in scoring.**

**Done-when:** valid pick returns nonzero; pick 9 → 0.0; cards_per_pick=2 → 0.0.

---

### Phase G — Master scoring + sorted output
**Module:** `draft_advisor/engine.py`

**Entry point:** `evaluate_pack(pack_cards, taken_cards, draft_state, baseline) -> list[Recommendation]`

**Pipeline per card:**
1. `lane = identify_main_colors(taken_cards, baseline)` (Phase A)
2. Compute pool metrics: creatures, early plays, hard removal, fixing, off-color playables
3. `base_score, base_reasons = blended_score(...)` (Phase B)
4. `power_bonus, bomb_reasons, is_bomb_candidate, z_score = bomb_bonus(...)` (Phase C)
5. `cast_mult, cast_reasons = cast_multiplier(...)` (Phase D)
6. `role_mult, role_reasons = needs_multiplier(...)` (Phase E)
7. `wheel = wheel_chance(...)` (Phase F)
8. `final_score = (base_score + power_bonus) * cast_mult * role_mult`
9. Basic land → score `0.0`, reason `"Basic Land (Skip)"` (or `"This is the only available option."` if single card)
10. If bomb candidate and score > 0: insert `"TRUE BOMB (High IWD)"` at front of reasons
11. `is_elite = z_score >= 1.5 and cast_mult > 0.4`

**Output:** `Recommendation(card_name, contextual_score, z_score, wheel_chance, reasoning, is_elite, tags)` sorted by `contextual_score` descending.

**Done-when:** on-lane bomb ranks first; basic land scores 0.

---

## Part 4 — Integration into your project

**Where to call it:** In your pack-event handler (when draft pack data arrives from the log listener), after metrics annotation is complete but before rendering:

```python
recommendations = evaluate_pack(pack_cards, taken_cards, draft_state, baseline)
```

**Input sources:**
- `pack_cards` → your listener's current pack array
- `taken_cards` → your listener's pool state
- `draft_state` → pick_number, pack_number, cards_per_pick, number_of_players, pack_size from your state machine
- `baseline` → per-set global_mean/std looked up by set_code; defaults 54.0/4.0

**UI mapping:** Sort your card rows by `contextual_score`; render `reasoning` as tooltips/labels; highlight `is_elite` cards; display `wheel_chance` where supported.

**Caching:** Compute lane + pool_metrics once per pack evaluation (they depend only on `taken_cards`, which change after each pick). Recompute per-card scoring whenever the pack is redisplayed or the pool changes.

**No changes required** to your log listener or UI beyond consuming the `Recommendation` list.

---

## Verification strategy (no reference datasets needed)

- Synthetic card/pool fixtures in pytest for each phase (as specified per phase above)
- Golden-test scenarios:
  1. **On-lane bomb** (high gihwr, in lane colors, pack 2) → top rank, score > 50
  2. **Off-color junk** (low gihwr, off-color, pack 3, no fixing) → score near 0, "Off-Color" reason
  3. **Creature-starved pool** (pack 2, few creatures) → creature card gets 1.25x boost
  4. **Basic land in pack** → score 0, "Basic Land (Skip)" reason
- Optional later cross-check: run both your engine and the reference engine on identical inputs and compare rankings (top-3 overlap)

---

## Open questions / assumptions to flag

1. **Per-archetype stats:** Does your metrics source provide archetype-keyed gihwr (e.g. `{"UB": 62.0}`)? If only global gihwr is available, Phase B degenerates to global-only scoring (still works).
2. **cards_per_pick / Pick-Two:** Does your listener report 1 vs 2 cards per pick? Needed for effective pick and wheel-chance gating.
3. **Hybrid mana parser:** Do you already parse `mana_cost` strings into payable color options? Phase D needs this; if not, fall back to treating every non-lane color symbol as off-color pip (conservative).
4. **pack_size source:** Where do you get pack size (14 vs 15)? Needed for wheel-chance gating.
5. **Baseline stats source:** Per-set mean/std table, or hardcoded 54/4 defaults?

---

