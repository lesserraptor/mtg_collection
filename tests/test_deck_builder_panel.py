"""Panel contract for the deck builder page shell and its one static view.

The suggestion result is stubbed per test; the panel still re-scores the active
variant through the real advisor engine, which is importable in this repo. The
panel is a single scrollable view: card categories, the sideboard category, and
the stats block below the rows, with a preview image pane. The MAIN / SIDEBOARD /
STATS tab strip and the drafted-pool section are gone; a legacy ``tab`` form
field is tolerated and ignored.
"""

import html as html_lib
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

import src.draft.deck_builder_adapter as deck_builder_adapter
import src.draft.scryfall_tags as scryfall_tags
import src.web.routes.deck_builder as deck_builder_routes
from db.schema import create_schema, open_db
from src.draft.state import DraftState
from src.web.app import app

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "src" / "web" / "templates"
PANEL_PARTIAL = TEMPLATES_DIR / "partials" / "deck_panel.html"
HX_HEADERS = {"HX-Request": "true"}
REQUIRED_VARIANT_KEYS = {"label", "deck_cards", "sideboard_cards", "rating", "record", "colors"}


class _DbWrapper:
    """Delegate execute/commit to the underlying sqlite connection."""

    def __init__(self, conn, db_path):
        self.conn = conn
        self.db = str(db_path)

    def execute(self, *args, **kwargs):
        return self.conn.execute(*args, **kwargs)

    def commit(self):
        return self.conn.commit()


@pytest.fixture
def client(tmp_path):
    db_path = tmp_path / "panel.db"
    conn = open_db(str(db_path))
    create_schema(conn)
    app.state.db = _DbWrapper(conn, db_path)
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.draft_state = DraftState()
    app.state.draft_state.taken_pool = []
    app.state.deck_builder = None
    client = TestClient(app, raise_server_exceptions=False)
    yield client
    conn.close()


def _pool(arena_id_base, size=6):
    return [
        {
            "arena_id": arena_id_base + i,
            "name": f"Pool Card {arena_id_base + i}",
            "colors": ["W"],
            "type_line": "Creature — Human",
            "types": ["Creature"],
            "mana_cost": "{1}{W}",
            "cmc": 2,
            "oracle_text": "",
            "deck_colors": {},
            "tags": [],
            "count": 1,
        }
        for i in range(size)
    ]


def _card(name, count=1, types=("Creature",), colors=("W",), mana_cost="{W}", cmc=1):
    return {
        "name": name,
        "count": count,
        "types": list(types),
        "colors": list(colors),
        "mana_cost": mana_cost,
        "cmc": cmc,
    }


def _basic(name, color, count):
    return _card(name, count=count, types=("Land", "Basic"), colors=(color,), mana_cost="", cmc=0)


def _variant(label, deck_cards, sideboard_cards, colors=("W",), rating=3.0, record="3-4"):
    return {
        "label": label,
        "deck_cards": deck_cards,
        "sideboard_cards": sideboard_cards,
        "rating": rating,
        "record": record,
        "colors": list(colors),
    }


def _stub_suggest(monkeypatch, variants):
    calls = []

    def fake(taken_cards, cache, event_type="PremierDraft"):
        calls.append(event_type)
        return [dict(v) for v in variants]

    # The route binds suggest_decks at import time; a session module may resolve it
    # through the adapter instead, so patch both bindings.
    monkeypatch.setattr(deck_builder_routes, "suggest_decks", fake, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "suggest_decks", fake, raising=False)
    return calls


def _two_variants():
    return [
        _variant(
            "White Weenie",
            [_card("Savannah Lions", count=40)],
            [_basic("Plains", "W", 3)],
            colors=("W",),
            rating=4.5,
            record="5-2",
        ),
        _variant(
            "Azorius Control",
            [
                _card("Serra Angel", count=38, mana_cost="{3}{W}{W}", cmc=5),
                _basic("Island", "U", 2),
            ],
            [],
            colors=("W", "U"),
            rating=3.0,
            record="3-4",
        ),
    ]


def _build_session(client):
    response = client.post(
        "/deck-builder/suggest",
        data={"event_type": "PremierDraft"},
        headers=HX_HEADERS,
    )
    assert response.status_code == 200, "building a session via /suggest must render the panel"
    return response.text


def _text(html):
    stripped = re.sub(r"<[^>]+>", " ", html)
    return re.sub(r"\s+", " ", html_lib.unescape(stripped))


def _group_blocks(html):
    blocks = []
    parts = re.split(r'(?=<div[^>]*class="[^"]*\bdeck-type-group\b)', html)[1:]
    for part in parts:
        header = re.search(r'class="deck-type-header"[^>]*>(.*?)</div>', part, re.S)
        if not header:
            continue
        label = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", header.group(1))).strip()
        rows = {}
        for chunk in part.split('<li class="deck-row')[1:]:
            name = re.search(r'class="deck-row-name">([^<]*)<', chunk)
            count = re.search(r'class="deck-row-count">(\d+)', chunk)
            if name and count:
                rows[name.group(1)] = int(count.group(1))
        blocks.append((label, rows))
    return blocks


def _is_sideboard(label):
    return label.lower().startswith("sideboard")


def _side_rows(html):
    for label, rows in _group_blocks(html):
        if _is_sideboard(label):
            return rows
    return {}


def _group_count(html, label):
    match = re.search(rf"{label}\s*\(\s*(\d+)\s*\)", _text(html), re.I)
    assert match, f"panel must render a {label} category with its count: {_text(html)[:2000]}"
    return int(match.group(1))


def _row_markup(html, name):
    for chunk in html.split('<li class="deck-row')[1:]:
        if re.search(rf'deck-row-name">\s*{re.escape(name)}\s*<', chunk):
            return chunk
    raise AssertionError(f"no deck row rendered for {name!r}: {html[:2000]}")


def _assert_no_tab_strip(html):
    assert "deck-tabs" not in html, "the MAIN/SIDEBOARD/STATS tab strip must be gone"
    for heading in ("MAIN DECK", "SIDEBOARD", "STATS"):
        assert heading not in html, f"the {heading} tab heading must be gone"


def _assert_stats_after_rows(html):
    assert re.search(r'(?:id|data-testid)="deck-stats"', html), "the panel must render a deck-stats block"
    assert 'id="deck-rows"' in html, "the panel must render the deck rows container"
    stats_at = html.index('id="deck-stats"')
    assert stats_at > html.index('id="deck-rows"'), (
        "the stats block must come after the deck rows in document order"
    )
    assert stats_at > html.rindex("deck-type-group"), (
        "the stats block must come after every card category, sideboard included"
    )


def test_page_shell_carries_panel_and_load_trigger(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(100)

    def boom(*args, **kwargs):
        raise AssertionError("GET /deck-builder must not call suggest_decks")

    monkeypatch.setattr(deck_builder_routes, "suggest_decks", boom, raising=False)
    monkeypatch.setattr(deck_builder_adapter, "suggest_decks", boom, raising=False)

    response = client.get("/deck-builder")

    assert response.status_code == 200
    html = response.text
    assert 'id="deck-panel"' in html
    assert 'hx-post="/deck-builder/suggest"' in html
    assert 'hx-trigger="load"' in html
    assert not re.search(r"<script\b[^>]*>[^<]*deck-builder/suggest", html), (
        "page must not render decks client-side"
    )
    assert "Drafted Pool" not in html, "the drafted-pool section must be removed from the page"
    _assert_no_tab_strip(html)


def test_suggest_with_hx_header_renders_panel(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(200)
    _stub_suggest(monkeypatch, _two_variants())

    response = client.post(
        "/deck-builder/suggest",
        data={"event_type": "PremierDraft"},
        headers=HX_HEADERS,
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    html = response.text
    assert 'id="deck-panel"' in html
    assert "White Weenie" in html
    assert "Azorius Control" in html
    assert 'hx-post="/deck-builder/view"' in html, "variant tabs must switch via /deck-builder/view"
    assert re.search(r"\b40\s*/\s*40\b", html), "40-card main deck must show a 40 / 40 badge"
    assert "Drafted Pool" not in html, "the panel must not render the drafted pool"
    _assert_no_tab_strip(html)
    assert _group_count(html, "Sideboard") == 3, "the sideboard category carries its own count"
    _assert_stats_after_rows(html)


def test_suggest_without_hx_header_returns_json(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(300)
    _stub_suggest(monkeypatch, _two_variants())

    response = client.post("/deck-builder/suggest", json={"event_type": "PremierDraft"})

    assert response.status_code == 200
    body = response.json()
    assert "variants" in body
    assert len(body["variants"]) == 2
    for variant in body["variants"]:
        assert REQUIRED_VARIANT_KEYS.issubset(variant.keys()), variant.keys()
    assert body["variants"][0]["label"] == "White Weenie"


def test_view_switches_active_variant(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(400)
    _stub_suggest(monkeypatch, _two_variants())
    _build_session(client)

    response = client.post("/deck-builder/view", data={"variant": "v1"}, headers=HX_HEADERS)

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    html = response.text
    assert 'id="deck-panel"' in html
    assert "Serra Angel" in html
    assert "Savannah Lions" not in html


def test_legacy_stats_tab_renders_the_static_panel_with_stats_below_rows(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(500)
    _stub_suggest(monkeypatch, _two_variants())
    _build_session(client)

    response = client.post(
        "/deck-builder/view",
        data={"variant": "v0", "tab": "stats"},
        headers=HX_HEADERS,
    )

    assert response.status_code == 200
    html = response.text
    _assert_no_tab_strip(html)
    _assert_stats_after_rows(html)
    assert re.search(r"avg|average", html, re.I), "stats block must report average CMC"
    assert "Savannah Lions" in html, "the legacy stats tab still renders the same deck rows"


def test_legacy_side_tab_renders_the_sideboard_category(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(600)
    _stub_suggest(monkeypatch, _two_variants())
    _build_session(client)

    response = client.post(
        "/deck-builder/view",
        data={"variant": "v0", "tab": "side"},
        headers=HX_HEADERS,
    )

    assert response.status_code == 200
    html = response.text
    _assert_no_tab_strip(html)
    assert _group_count(html, "Sideboard") == 3
    assert _side_rows(html)["Plains"] == 3, "the sideboard category lists the sideboard cards"


def test_legacy_side_tab_shows_an_empty_sideboard_category(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(700)
    _stub_suggest(monkeypatch, _two_variants())
    _build_session(client)

    response = client.post(
        "/deck-builder/view",
        data={"variant": "v1", "tab": "side"},
        headers=HX_HEADERS,
    )

    assert response.status_code == 200
    html = response.text
    assert _group_count(html, "Sideboard") == 0, "an empty sideboard keeps its category and count"
    assert "Sideboard is empty" not in html


def test_legacy_tabs_are_tolerated_and_render_the_same_panel(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(750)
    _stub_suggest(monkeypatch, _two_variants())
    _build_session(client)

    side = client.post(
        "/deck-builder/view", data={"variant": "v0", "tab": "side"}, headers=HX_HEADERS
    )
    main = client.post(
        "/deck-builder/view", data={"variant": "v0", "tab": "main"}, headers=HX_HEADERS
    )

    assert side.status_code == 200
    assert main.status_code == 200
    assert side.text == main.text, "a legacy tab value must not change the static panel"


def test_panel_renders_a_preview_pane_and_row_hover_targets(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(800)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Preview Deck",
                [{**_card("Known Card", count=40), "arena_id": 4321}],
                [],
            )
        ],
    )

    html = _build_session(client)

    assert 'id="deck-preview-img"' in html, "the static view needs a preview image pane"
    row = _row_markup(html, "Known Card")
    assert "deck-preview-img" in row, "each resolvable row targets the preview pane"
    assert re.search(r'onmouseover="[^"]*deck-preview-img[^"]*\bsrc\b', row), (
        f"the row hover must set the preview image src inline: {row}"
    )


def test_stats_block_renders_the_curve_filter_and_two_curve_segments(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(900)
    _stub_suggest(monkeypatch, _two_variants())

    html = _build_session(client)

    _assert_stats_after_rows(html)

    stats_at = html.index('id="deck-stats"')
    stats_tag = re.search(r'<div[^>]*id="deck-stats"[^>]*>', html)
    assert stats_tag, "the deck-stats container must render"
    assert "data-curve-filter" not in stats_tag.group(0), (
        "the server render must leave the curve filter to CSS defaults"
    )

    all_buttons = list(re.finditer(r'<button[^>]*data-curve-filter="all"[^>]*>', html))
    assert all_buttons, "the curve filter needs an All spells button"
    for button in all_buttons:
        assert button.start() > stats_at, (
            "every All spells button must sit after the stats block open tag"
        )

    active_buttons = re.findall(
        r'<button[^>]*class="[^"]*\bcurve-filter-btn\b[^"]*\bactive\b[^"]*"[^>]*>', html
    )
    assert len(active_buttons) == 1, "exactly one curve filter button starts active"
    assert 'data-curve-filter="all"' in active_buttons[0], "the All spells button starts active"
    assert 'aria-pressed="true"' in active_buttons[0], (
        "the All spells button must expose aria-pressed"
    )

    buckets = re.findall(r'<li class="deck-curve-bucket">(.*?)</li>', html, re.S)
    assert len(buckets) == 6, "the curve must render six buckets"
    for index, bucket in enumerate(buckets, start=1):
        spell_at = bucket.find("deck-curve-seg-spell")
        creature_at = bucket.find("deck-curve-seg-creature")
        assert spell_at != -1, f"bucket {index} needs a non-creature segment"
        assert creature_at != -1, f"bucket {index} needs a creature segment"
        assert spell_at < creature_at, (
            f"bucket {index} must stack non-creatures above creatures"
        )
        for count_class in (
            "deck-count-all",
            "deck-count-creatures",
            "deck-count-non-creatures",
        ):
            assert count_class in bucket, f"bucket {index} needs a {count_class} span"


def test_panel_partial_has_no_load_trigger():
    assert PANEL_PARTIAL.exists(), "partials/deck_panel.html is missing"
    source = PANEL_PARTIAL.read_text()
    assert 'id="deck-panel"' in source
    assert 'hx-trigger="load"' not in source, (
        "the load trigger belongs to the page shell; inside the partial it loops"
    )


def _install_tag_loaders(monkeypatch, by_name=None, by_arena=None):
    monkeypatch.setattr(
        scryfall_tags,
        "load_tags",
        lambda set_code, allow_fetch=False: by_name or {},
    )
    monkeypatch.setattr(
        scryfall_tags,
        "load_arena_tags",
        lambda set_code, allow_fetch=False: by_arena or {},
    )


def test_stats_block_renders_the_three_extra_blocks_after_the_curve(client, monkeypatch):
    app.state.draft_state.taken_pool = _pool(1000)
    _stub_suggest(monkeypatch, _two_variants())
    _install_tag_loaders(monkeypatch)

    html = _build_session(client)

    assert scryfall_tags.scryfall_fetch_count == 0, (
        "rendering the panel must never fetch from Scryfall"
    )

    curve_at = html.index("Curve")
    positions = []
    for heading in ("Mana sources", "Creature types", "Tagged cards"):
        assert heading in html, f"the stats block must render a {heading} heading"
        assert html.index(heading) > curve_at, f"{heading} must sit after the Curve section"
        positions.append(html.index(heading))
    assert positions == sorted(positions), (
        "the extra blocks must render mana sources, then creature types, then tags"
    )


def test_stats_block_says_no_tag_data_when_the_set_has_no_tag_file(client, monkeypatch):
    app.state.draft_state.set_code = "ZZZ"
    app.state.draft_state.taken_pool = _pool(1100)
    _stub_suggest(monkeypatch, _two_variants())
    _install_tag_loaders(monkeypatch)

    html = _build_session(client)
    text = _text(html)

    assert "no tag data for" in text
    assert "no tagged cards yet" not in text


def test_stats_block_says_no_tag_data_yet_without_a_set_code(client, monkeypatch):
    app.state.draft_state.set_code = ""
    app.state.draft_state.taken_pool = _pool(1150)
    _stub_suggest(monkeypatch, _two_variants())
    _install_tag_loaders(monkeypatch, by_name={"Tagged Hero": ["removal"]})

    html = _build_session(client)
    text = _text(html)

    assert "no tag data yet" in text
    assert "no tag data for" not in text


def test_stats_block_says_no_tagged_cards_yet_when_the_deck_has_no_tags(client, monkeypatch):
    app.state.draft_state.set_code = "ZZZ"
    app.state.draft_state.taken_pool = _pool(1200)
    _stub_suggest(monkeypatch, _two_variants())
    _install_tag_loaders(monkeypatch, by_name={"Unrelated Card": ["removal"]})

    html = _build_session(client)
    text = _text(html)

    assert "no tagged cards yet" in text
    assert "no tag data for" not in text


def test_stats_block_lists_mana_sources_creature_types_and_tagged_cards(client, monkeypatch):
    app.state.draft_state.set_code = "ZZZ"
    app.state.draft_state.taken_pool = _pool(1300)
    _stub_suggest(
        monkeypatch,
        [
            _variant(
                "Green Deck",
                [
                    {
                        **_card("Forest", count=10, types=("Land", "Basic"), colors=("G",), mana_cost="", cmc=0),
                        "type_line": "Basic Land — Forest",
                    },
                    {
                        **_card("Human", count=4),
                        "type_line": "Creature — Human",
                    },
                    {
                        **_card("Tagged Hero", count=3),
                        "type_line": "Creature — Goblin",
                    },
                ],
                [],
                colors=("G",),
            )
        ],
    )
    _install_tag_loaders(monkeypatch, by_name={"Tagged Hero": ["removal"]})

    html = _build_session(client)
    text = _text(html)

    assert re.search(r"Green\s*10", text), f"10 Forests must render as 10 green sources: {text}"
    assert re.search(r"Human\s*4", text), f"the creature type block must list Human 4: {text}"
    assert re.search(r"Goblin\s*3", text), f"the creature type block must list Goblin 3: {text}"
    assert re.search(r"removal\s*3", text), f"the tag block must list removal 3: {text}"
