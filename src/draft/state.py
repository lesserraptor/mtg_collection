from dataclasses import dataclass, field
from enum import Enum, auto


class DraftPhase(Enum):
    IDLE = auto()
    DRAFT_STARTED = auto()
    PACK_OFFERED = auto()
    PICK_MADE = auto()
    DRAFT_COMPLETE = auto()


@dataclass
class DraftState:
    phase: DraftPhase = DraftPhase.IDLE
    set_code: str = ""          # e.g. "MKM"
    format: str = ""            # e.g. "PremierDraft"
    pack_num: int = 0
    pick_num: int = 0
    pack_cards: list[int] = field(default_factory=list)   # arena_ids in current pack
    taken_cards: list[int] = field(default_factory=list)  # arena_ids picked so far
    advisor_mode: str = "simple"  # "simple" or "mtg_draft" — active advisor per draft session
    taken_pool: list[dict] = field(default_factory=list)  # drafted card dicts for deck building
    picks_recorded: int = 0  # how many taken_cards entries are already in taken_pool
    ratings: dict[int, dict[str, float | None]] = field(default_factory=dict)  # {arena_id: {field: value}} — user's selected group
    ratings_all: dict[int, dict[str, float | None]] = field(default_factory=dict)  # all-player ratings
    ratings_top: dict[int, dict[str, float | None]] = field(default_factory=dict)  # top-player ratings
    last_fetched_format: str = ""  # track format used for last ratings fetch
    file_offset: int = 0        # byte offset into Player.log
    entry_cost_gold: int = 0
    wins: int = 0
