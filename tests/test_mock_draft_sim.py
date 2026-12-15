"""Behaviour locks for the pure 8-seat draft simulator in scripts/mock_draft_log.py."""

import json
import random
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import scripts.mock_draft_log as mock_draft_log
from scripts.mock_draft_log import (
    LOG_PATH,
    ROUNDS,
    build_round_packs,
    parse_args,
    rarest_cards,
    simulate_draft,
)

RARITY_RANK = {"mythic": 4, "rare": 3, "uncommon": 2, "common": 1}


def make_by_rarity() -> dict[str, list[int]]:
    return {
        "mythic": list(range(9000, 9010)),
        "rare": list(range(8000, 8020)),
        "uncommon": list(range(7000, 7040)),
        "common": list(range(6000, 6080)),
    }


def rarity_lookup(by_rarity: dict[str, list[int]]) -> dict[int, str]:
    return {aid: rarity for rarity, ids in by_rarity.items() for aid in ids}


def rarest_pick(cards_per_pick: int = 1):
    def pick(round_num, pick_num, offered, rarity_of):
        return rarest_cards(offered, rarity_of, cards_per_pick)

    return pick


def lowest_pick(cards_per_pick: int):
    def pick(round_num, pick_num, offered, rarity_of):
        return sorted(
            offered,
            key=lambda aid: (RARITY_RANK.get(rarity_of.get(aid, ""), 0), -aid),
        )[:cards_per_pick]

    return pick


def log_state() -> tuple[int, int] | None:
    if not LOG_PATH.exists():
        return None
    stat = LOG_PATH.stat()
    return (stat.st_mtime_ns, stat.st_size)


def test_three_rounds_deal_one_pack_per_seat():
    random.seed(1)
    result = simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    assert len(result.packs_by_round) == ROUNDS == 3
    assert [len(packs) for packs in result.packs_by_round] == [8, 8, 8]


def test_initial_packs_have_pack_size_unique_cards():
    random.seed(2)
    for _ in range(ROUNDS):
        packs = build_round_packs(make_by_rarity(), 8, 14)
        assert len(packs) == 8
        for pack in packs:
            assert len(pack) == 14
            assert len(set(pack)) == 14


def test_round_one_passes_left():
    random.seed(3)
    result = simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    round_one = [pick.pack_index for pick in result.picks if pick.round_num == 1]
    assert round_one == [0, 7, 6, 5, 4, 3, 2, 1]


def test_round_two_passes_right():
    random.seed(3)
    result = simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    round_two = [pick.pack_index for pick in result.picks if pick.round_num == 2]
    assert round_two == [0, 1, 2, 3, 4, 5, 6, 7]


def test_round_three_passes_left_again():
    random.seed(3)
    result = simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    round_three = [pick.pack_index for pick in result.picks if pick.round_num == 3]
    assert round_three == [0, 7, 6, 5, 4, 3, 2, 1]


def test_offered_pack_size_shrinks_to_one_each_round():
    random.seed(4)
    result = simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    for round_num in (1, 2, 3):
        sizes = [
            len(pick.offered)
            for pick in result.picks
            if pick.round_num == round_num
        ]
        assert sizes == list(range(8, 0, -1))


def test_rarest_cards_prefers_mythic_then_rare_then_uncommon_then_common():
    rarity_of = {1: "common", 2: "uncommon", 3: "rare", 4: "mythic"}

    assert rarest_cards([1, 2, 3, 4], rarity_of, 4) == [4, 3, 2, 1]
    assert rarest_cards([1, 2, 3, 4], rarity_of, 1) == [4]


def test_rarest_cards_unknown_rarity_ranks_lowest():
    rarity_of = {10: "rare", 20: "", 30: "bogus"}

    assert rarest_cards([20, 10, 30], rarity_of, 3) == [10, 20, 30]


def test_rarest_cards_tie_break_is_lowest_arena_id_and_deterministic():
    rarity_of = {5: "rare", 3: "rare", 9: "rare"}

    first = rarest_cards([9, 3, 5], rarity_of, 2)
    second = rarest_cards([5, 9, 3], rarity_of, 2)

    assert first == [3, 5]
    assert first == second


def test_bots_take_the_rarest_cards_leaving_only_commons():
    by_rarity = make_by_rarity()
    rarity_of = rarity_lookup(by_rarity)

    random.seed(5)
    result = simulate_draft(by_rarity, 8, 7, lowest_pick(2), cards_per_pick=2)

    for round_packs in result.packs_by_round:
        leftover = [card for pack in round_packs for card in pack]
        assert len(leftover) == 8
        assert {rarity_of[card] for card in leftover} == {"common"}


def test_player_pool_is_three_rounds_of_picks_in_pick_order():
    random.seed(6)
    result = simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    assert len(result.pool) == 3 * 8
    assert result.pool == [card for pick in result.picks for card in pick.picked]
    assert all(len(pick.picked) == 1 for pick in result.picks)


def test_custom_pick_fn_taking_last_offered_card_is_honoured():
    def last_card(round_num, pick_num, offered, rarity_of):
        return [offered[-1]]

    random.seed(6)
    result = simulate_draft(make_by_rarity(), 8, 8, last_card)

    for pick in result.picks:
        assert pick.picked == (pick.offered[-1],)
    assert result.pool == [pick.offered[-1] for pick in result.picks]


def test_same_seed_reproduces_identical_draft():
    by_rarity = make_by_rarity()

    random.seed(1234)
    first = simulate_draft(by_rarity, 8, 8, rarest_pick())
    random.seed(1234)
    second = simulate_draft(by_rarity, 8, 8, rarest_pick())

    assert first.picks == second.picks
    assert first.pool == second.pool


def test_different_seeds_produce_different_draft():
    by_rarity = make_by_rarity()

    random.seed(1)
    first = simulate_draft(by_rarity, 8, 8, rarest_pick())
    random.seed(2)
    second = simulate_draft(by_rarity, 8, 8, rarest_pick())

    assert [pick.offered for pick in first.picks] != [
        pick.offered for pick in second.picks
    ]


def test_eight_seats_by_eight_cards_yields_twenty_four_picks():
    random.seed(7)
    result = simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    assert len(result.picks) == 24
    assert len(result.pool) == 24
    for round_num in (1, 2, 3):
        round_picks = [p for p in result.picks if p.round_num == round_num]
        assert len(round_picks) == 8


def test_picktwo_uses_floor_division_and_reports_remainder_packs():
    random.seed(7)
    result = simulate_draft(
        make_by_rarity(), 8, 7, rarest_pick(2), cards_per_pick=2
    )

    for round_num in (1, 2, 3):
        round_picks = [p for p in result.picks if p.round_num == round_num]
        assert len(round_picks) == 7 // 2 == 3
        assert [len(p.offered) for p in round_picks] == [7, 5, 3]
    assert len(result.pool) == 3 * 3 * 2

    for round_packs in result.packs_by_round:
        assert sum(len(pack) for pack in round_packs) == 8


def test_picktwo_even_pack_size_empties_every_pack():
    random.seed(8)
    result = simulate_draft(
        make_by_rarity(), 8, 8, rarest_pick(2), cards_per_pick=2
    )

    assert len(result.picks) == 12
    assert len(result.pool) == 24
    assert sum(
        len(pack) for round_packs in result.packs_by_round for pack in round_packs
    ) == 0


def test_simulation_does_not_touch_player_log(tmp_path, monkeypatch):
    fake_log = tmp_path / "Player.log"
    monkeypatch.setattr(mock_draft_log, "LOG_PATH", fake_log)
    real_log_before = log_state()

    random.seed(9)
    simulate_draft(make_by_rarity(), 8, 8, rarest_pick())

    assert not fake_log.exists()
    assert log_state() == real_log_before


def test_parse_args_defaults_and_validation():
    namespace = parse_args([])
    assert (
        namespace.set_code,
        namespace.fmt,
        namespace.seats,
        namespace.pack_size,
    ) == ("fin", "premier", 8, 14)

    overrides = parse_args(["fin", "--seats", "4", "--pack-size", "6"])
    assert overrides.seats == 4
    assert overrides.pack_size == 6

    with pytest.raises(SystemExit):
        parse_args(["--seats", "1"])


def test_parse_args_rejects_picktwo_pack_size_below_two():
    with pytest.raises(SystemExit):
        parse_args(["fin", "--format", "picktwo", "--pack-size", "1"])


def _stub_card_meta(monkeypatch) -> None:
    monkeypatch.setattr(
        mock_draft_log,
        "get_card_meta",
        lambda aid: {
            "arena_id": aid,
            "name": f"Card {aid}",
            "colors": "",
            "type_line": "",
            "mana_cost": "",
            "cmc": 0,
            "oracle_text": "",
            "set_code": "",
            "rarity": "",
            "image_uri_front": "",
        },
    )


def _patch_input(monkeypatch, responses, calls=None):
    pending = iter(responses)

    def fake_input(prompt=""):
        if calls is not None:
            calls.append(prompt)
        return next(pending)

    monkeypatch.setattr("builtins.input", fake_input)


def test_prompt_interactive_pick_single_returns_one_card(monkeypatch):
    _stub_card_meta(monkeypatch)
    _patch_input(monkeypatch, ["1"])
    pack = [6000, 6001, 6002]

    chosen = mock_draft_log.prompt_interactive_pick(0, 0, pack)

    assert chosen == [6000]


def test_prompt_interactive_pick_two_returns_distinct_cards_in_input_order(monkeypatch):
    _stub_card_meta(monkeypatch)
    _patch_input(monkeypatch, ["3 1"])
    pack = [6000, 6001, 6002]

    chosen = mock_draft_log.prompt_interactive_pick(0, 0, pack, count=2)

    assert chosen == [6002, 6000]


def test_prompt_interactive_pick_two_accepts_comma_separated_input(monkeypatch):
    _stub_card_meta(monkeypatch)
    _patch_input(monkeypatch, ["2,3"])
    pack = [6000, 6001, 6002, 6003]

    chosen = mock_draft_log.prompt_interactive_pick(0, 0, pack, count=2)

    assert chosen == [6001, 6002]


@pytest.mark.parametrize(
    "invalid",
    ["1 1", "1 99", "1", "1 2 3", "a b", "1 x"],
)
def test_prompt_interactive_pick_two_reprompts_then_accepts(monkeypatch, invalid):
    _stub_card_meta(monkeypatch)
    _patch_input(monkeypatch, [invalid, "1 2"])
    pack = [6000, 6001, 6002]

    chosen = mock_draft_log.prompt_interactive_pick(0, 0, pack, count=2)

    assert chosen == [6000, 6001]


@pytest.mark.parametrize("signal", [EOFError, KeyboardInterrupt])
def test_prompt_interactive_pick_aborts_on_eof_or_interrupt(monkeypatch, signal):
    _stub_card_meta(monkeypatch)

    def boom(prompt=""):
        raise signal

    monkeypatch.setattr("builtins.input", boom)

    chosen = mock_draft_log.prompt_interactive_pick(0, 0, [6000, 6001], count=2)

    assert chosen is None


def test_prompt_interactive_pick_aborts_when_pack_smaller_than_count(monkeypatch):
    _stub_card_meta(monkeypatch)
    _patch_input(monkeypatch, [])

    chosen = mock_draft_log.prompt_interactive_pick(0, 0, [6000], count=2)

    assert chosen is None


def test_prompt_interactive_pick_rejects_duplicate_arena_ids_in_pack(monkeypatch):
    _stub_card_meta(monkeypatch)
    _patch_input(monkeypatch, ["1 2", "3 4"])
    pack = [6000, 6000, 6001, 6002]

    chosen = mock_draft_log.prompt_interactive_pick(0, 0, pack, count=2)

    assert chosen == [6001, 6002]


def _patch_e2e(monkeypatch, tmp_path):
    fake_log = tmp_path / "Player.log"
    monkeypatch.setattr(mock_draft_log, "LOG_PATH", fake_log)
    monkeypatch.setattr(mock_draft_log, "get_cards_by_rarity", lambda set_code: make_by_rarity())
    _stub_card_meta(monkeypatch)
    return fake_log


def _parse_taken_cards(log_path: Path) -> list[int]:
    from src.draft.log_scanner import _process_line
    from src.draft.state import DraftState

    state = DraftState()
    with open(log_path, encoding="utf-8", errors="replace") as f:
        for line in f:
            _process_line(line, state)
    return list(state.taken_cards)


def _parse_picktwo_offers_and_picks(log_path: Path) -> tuple[list[list[int]], list[list[int]]]:
    offers: list[list[int]] = []
    picks: list[list[int]] = []
    with open(log_path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if "Draft.Notify " in line:
                data = json.loads(line.split("Draft.Notify ", 1)[1])
                offers.append(
                    [int(x) for x in data["PackCards"].split(",") if x.strip()]
                )
            elif "EventPlayerDraftMakePick" in line:
                outer = json.loads(line[line.index("{"):])
                request = outer["request"]
                data = json.loads(request) if isinstance(request, str) else request
                picks.append(list(data["GrpIds"]))
    return offers, picks


def test_interactive_picktwo_end_to_end_prompts_each_pick_for_two(tmp_path, monkeypatch):
    fake_log = _patch_e2e(monkeypatch, tmp_path)
    calls: list[str] = []
    _patch_input(monkeypatch, ["1 2"] * 100, calls=calls)

    mock_draft_log.main(
        ["fin", "--format", "picktwo", "--interactive", "--auto", "--verify"]
    )

    taken = _parse_taken_cards(fake_log)
    offers, picks = _parse_picktwo_offers_and_picks(fake_log)
    assert len(taken) == ROUNDS * 14 == 42
    assert len(calls) == 3 * (14 // 2) == 21
    assert all("Pick 2 card" in prompt for prompt in calls)
    assert len(offers) == len(picks) == 21
    assert [tuple(pick[:2]) for pick in picks] == [
        tuple(offer[:2]) for offer in offers
    ]


@pytest.mark.parametrize("signal", [EOFError, KeyboardInterrupt])
def test_start_prompt_abort_does_not_crash(tmp_path, monkeypatch, capsys, signal):
    _patch_e2e(monkeypatch, tmp_path)

    def abort(prompt=""):
        raise signal

    monkeypatch.setattr("builtins.input", abort)

    mock_draft_log.main(["fin", "--format", "picktwo"])

    assert "Stopped." in capsys.readouterr().out
