# Advisor UI and Data Surfaces

Where each advisor surface lives, what it reads, and what it costs. Paths are relative to the app root (`mtg/`).

## Lane

`AdvisorRecommendations` (`src/draft/log_scanner.py:572`) is a `dict` subclass keyed by arena id, carrying two per-render scalars: `.lane` (display string, default `All Decks`) and `.lane_colors` (list of colour letters). The adapter exposes the same pair as `last_lane` / `last_lane_colors` after each recommendation pass.

The pack header renders `Lane <PAIR>` in `span.draft-lane` (`src/web/templates/partials/draft_pack.html:8`). It is omitted when the lane is `All Decks`, and in simple mode.

The lane is a per-render scalar, not a per-card value: every card in a pack shares the lane the engine inferred for that pick.

## Wheel chance

`rec.wheel_chance` is a percentage (0-100). It renders as `span.advisor-wheel` in its own pill pinned just above the score chip: `position: absolute` inside `.advisor-chip`, `bottom: calc(100% + 2px)`, right-aligned. That is deliberate. Inline in the chip's flex row it read as a second score, and it took ~25px of width from the reason text.

The label is the `↻` glyph followed by the rounded percentage, e.g. `↻ 71%`. A dark blue pill with its own border. Its `title` states the meaning, but the tooltip never fires: the whole chip is `pointer-events: none` so the tile's click survives, and the attribute only serves as the accessible description.

The pill renders only when the displayed value is at least 1%, so a 0.4% chance is hidden rather than shown as `↻ 0%`. The value is 0 outright when the engine cannot compute it: pick >= 9, pack size < 9, or Pick-Two. A missing wheel pill therefore means "not computable", not "no chance".

## Reason text

Base CSS keeps the reason on one ellipsized line. `.card-tile:hover .advisor-reason` expands it to at most 4.6em — about four lines. `.advisor-chip` keeps `pointer-events: none` so the tile's HTMX click handler is never swallowed by the chip.

Touch devices have no hover, so they get the ellipsized line only.

## Otags

`src/draft/scryfall_tags.py` harvests Scryfall oracle tags: 11 `otag:` queries against `https://api.scryfall.com/cards/search?q=set:{CODE} ({otag})`, paginated, spaced 0.5 s apart, with backoff on 429.

Results cache to `data/scryfall_otags/{set_lower}_otags.json` — 12 h freshness, atomic write. CLI: `python -m src.draft.scryfall_tags FRA [--force]`.

Tags are joined to cards by arena id first, by card name second. Scryfall's FRA records carry no `arena_id`, so on FRA the name map is the one that resolves.

Warming runs on a background daemon thread next to the advisor warm path — never on the render path. FRA harvest result: 216 cards, 78 `removal`, 25 `fixing_ramp`.

## Archetype data

Archetype rows are cached under `archetype:v1:{SET}:{FMT}:{PAIR}` and fetched with the request param `colors=<PAIR>`. The `v1:` prefix is deliberate isolation from the `v2:` scan: pair rows can never enter `MtgDraftMetrics` and shift the global mean and standard deviation.

One fetch per lane pair, on demand. Pairs the draft never touches are never fetched.

## Pool panel

`section.draft-pool` sits under the pack grid (`draft_pack.html:102`). It is built from `state.taken_pool` plus ratings already loaded — no DB query, no HTTP.

One row per distinct card; duplicates collapse to `×N`. Columns: name, mana value, colours, rarity, and win rate only outside advisor mode. The section is skipped entirely when the pool is empty.

## Ring ranking

In advisor mode the gold/silver/bronze 1-2-3 rings follow advisor `score` — the contextual engine score — not the selected 17lands metric (`src/draft/log_scanner.py:804-817`). Metric ordering, including the on-colour/off-colour split, is only the fallback when no advisor recommendations exist.

## Reason catalogue

Reasons that are now reachable:

- `Critical: Needs Removal`
- the `fixing_ramp` half of `Critical: Needs Fixing`
- `Premium Removal Splash`
- `Bomb Splash`
- `Greedy Bomb Splash`
- `Better/Worse in <pair>`

The archetype reason has two gates: `samples >= 10` and `|delta| >= 5.0` percentage points. So it fires on roughly a third of cards, not all of them.

Measured on real FRA data across four packs at picks 1, 5, 22 and 31, the archetype reason fires on 4-5 of 14 cards per pack. Example strings: `Better in WU (+6.5)`, `Worse in WU (-6.8)`, `Better in WU (+13.5)`, `Worse in WU (-28.1)`.
