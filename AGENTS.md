# AGENTS.md — MTGA Collection Browser

NEVER do these things:
- roll back work you've done without confirming with the user
- delete a database without confirming with the user

## Quick start

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m uvicorn src.web.app:app --host 0.0.0.0 --port 8000
```

Or use `./run.sh` (assumes `.venv` exists).

## Architecture

FastAPI web app (`src/web/app.py`) with SQLite backend (`data/mtga_collection.db`). HTMX + Jinja2 templates for the frontend. No separate build step.

### Key directories

| Path | Purpose |
|---|---|
| `src/web/app.py` | FastAPI entrypoint, mounts all route routers |
| `src/web/routes/` | Page routes: cards, decks, analysis, settings, draft, sets, changes, images, deck builder |
| `src/db/schema.py` | SQLite schema (tables: cards, collection, decks, deck_lines, meta, errata, deck_versions, collection_snapshots) |
| `src/db/ingest_cli.py` | Full data pipeline CLI (CardDB → Scryfall → Collection → Errata) |
| `src/db/ingest.py` | Scryfall bulk download + enrichment |
| `src/db/mtga_card_db.py` | Native MTGA CardDatabase (.mtga SQLite) parser |
| `src/collection.py` | Collection JSON parsing |
| `src/draft/` | Draft log scanner + 17Lands integration |
| `src/draft/seventeenlands_cache.py` | Shared on-disk 17Lands cache (SQLite `draft_advisor_cache` table) + `MtgDraftMetrics` adapter |
| `src/draft/seventeen_lands.py` | Async 17Lands ratings client — reads the shared cache, HTTP only on a cache miss |
| `src/web/routes/deck_builder.py` | Deck-builder panel routes: suggest, view/tab, per-row moves, auto-lands, save (writes a Saved deck), export |
| `src/draft/deck_edit_state.py` | In-memory edit state for the deck-builder panel |
| `src/draft/deck_builder_adapter.py` | Bridge from the app to the vendored `mtg_draft` deck engine |
| `src/web/templates/partials/deck_*.html` | Deck-builder partials: `deck_list`, `deck_panel` (main column + sticky 340px preview pane), `deck_record`, `deck_rows` (− n + quantity controls, mana pips), `deck_stats` |
| `scripts/deck_builder_smoke.py` | Headless deck-builder smoke check (temp DB, TestClient, no network) |
| `src/watcher.py` | File watcher for live collection updates |
| `src/config.py` | `PROJECT_ROOT` and `DATA_DIR` (`data/`) |
| `data/scryfall_otags/` | Cached Scryfall oracle tags (`fra_otags.json`, `trk_otags.json`) used by the advisor |

### Data flow

1. **Native CardDB** — reads `Raw_CardDatabase_*.mtga` from Steam/Proton install
2. **Scryfall enrichment** — downloads ~2GB bulk JSON, enriches with images/metadata
3. **Collection upsert** — reads collection JSON (auto-detected from Proton path)
4. **Errata** — applies manual corrections from `src/db/errata.py`
5. **17Lands ratings** — `src/draft/seventeen_lands.py` reads the shared on-disk cache (`src/draft/seventeenlands_cache.py`, SQLite table `draft_advisor_cache`) and calls the 17Lands HTTP API only on a miss; rates are computed at read time; user-group toggle + LATE/TOP+ badges
6. **Deck builder** — `src/web/routes/deck_builder.py` drives `src/draft/deck_edit_state.py` (current edit state) through `src/draft/deck_builder_adapter.py` (the only bridge from the app into the vendored `mtg_draft` deck engine); each row's `−`/`+` moves one copy between mainboard and sideboard without changing the per-name total; Save writes a Saved deck (`is_saved=1`, `is_potential=0`) with its sideboard in one transaction; `scripts/deck_builder_smoke.py` exercises the panel headlessly

## Commands

| Task | Command |
|---|---|
| Run dev server | `./run.sh` or `python -m uvicorn src.web.app:app --host 0.0.0.0 --port 8000` |
| Full data ingest | `python src/db/ingest_cli.py` |
| Ingest without MTGA installed | `python src/db/ingest_cli.py --skip-mtga-card-db` |
| Use cached Scryfall data | `python src/db/ingest_cli.py --skip-download` |
| Skip collection load | `python src/db/ingest_cli.py --skip-collection` |
| Run tests | `.venv/bin/python -m pytest tests/ -q` |
| Deck-builder smoke check | `python scripts/deck_builder_smoke.py [--keep] [--verbose]` |
| Bundle for transfer | `./pack.sh` |

## Important notes

- **`data/` is gitignored** — contains the SQLite DB and Scryfall cache. Never commit anything from `data/`.
- **Python 3.13+** — code uses modern syntax (`Path | None`, walrus operator, etc.)
- **Tests exist** — `tests/` holds the pytest suite (314 passing, 4 skipped). Run `.venv/bin/python -m pytest tests/ -q`. There is still no lint or type-check configuration.
- **`mtg_draft/**` is vendored upstream** (sibling repo at `../mtg_draft/`) — never edit it. Reach the engine only through `src/draft/deck_builder_adapter.py` (deck builder) or `src/draft/advisor_adapter.py` (live draft advisor).
- **Draft scanner** is NOT started automatically — use the "Start Listening" button on `/draft` in the web UI
- The DB uses WAL mode with mmap for performance; connection is shared across routes with `check_same_thread=False`

## Safety rules

1. **Never delete or overwrite project data files** — Never run `rm`, `git reset --hard`, or overwrite files in `data/` without explicit user consent.
2. **Use `/tmp` for testing** — When testing DB operations, create temp DBs in `/tmp/opencode/` instead of `data/`.
3. **Confirm destructive commands** — Before any command that modifies or deletes existing project files, ask "Are you sure?" and wait for confirmation.
4. **Ask before destructive operations** — If a task requires deleting files, resetting the DB, or making irreversible changes, explicitly ask the user first.
