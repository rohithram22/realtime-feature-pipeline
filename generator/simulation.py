"""A small, deterministic model of how people use a music app.

No Kafka here: this module only decides WHAT happens next. `produce.py` decides
WHEN to send it. Keeping them apart lets us unit-test the behaviour without a broker.

The model in one paragraph:
  * A few users are very active and most are not (Zipf distribution).
  * Each user has a taste: a strong preference for one or two genres.
  * A few songs are hits and most are rarely played (Zipf again, per genre).
  * A user listens in sessions: play -> (pause -> play) -> skip or finish ->
    sometimes rate -> next song ... -> eventually the session ends.
  * Users skip songs outside their taste more often, and rate them lower.
    That gives our features (skip rate, top genre) a real signal to find.
"""
from __future__ import annotations

import random
import uuid
from bisect import bisect_left
from dataclasses import dataclass
from itertools import accumulate

import numpy as np

from common.schema import Action, Genre, UserEvent

GENRES = [g.value for g in Genre]


@dataclass
class SimConfig:
    n_users: int = 5_000
    n_items: int = 20_000
    user_skew: float = 1.0          # Zipf exponent for user activity (higher = a few users dominate)
    item_skew: float = 1.1          # Zipf exponent for song popularity within a genre
    taste_focus: float = 0.3        # Dirichlet alpha; lower = users stick to fewer genres
    pause_prob: float = 0.06        # while playing, chance the next action is a pause
    rate_prob: float = 0.20         # after finishing a song, chance the user rates it
    session_end_prob: float = 0.08  # after each song, chance the session ends
    late_fraction: float = 0.0      # share of events whose event_time lies in the past
    late_min_s: float = 5.0
    late_max_s: float = 120.0
    seed: int = 42


@dataclass
class _UserState:
    phase: str = "idle"         # idle | playing | paused | finished | between
    session_id: str | None = None
    item_id: int | None = None


def _zipf_weights(n: int, s: float) -> list[float]:
    return [1.0 / (rank ** s) for rank in range(1, n + 1)]


class Simulation:
    def __init__(self, cfg: SimConfig):
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        np_rng = np.random.default_rng(cfg.seed)

        # Who acts next: Zipf weights, shuffled so the heavy users aren't ids 0, 1, 2...
        weights = _zipf_weights(cfg.n_users, cfg.user_skew)
        self.rng.shuffle(weights)
        self.user_weights = weights
        self._user_cum = list(accumulate(weights))

        # Each user's taste: a probability over genres, usually peaked on 1-2 genres.
        self.taste = np_rng.dirichlet([cfg.taste_focus] * len(GENRES), size=cfg.n_users)
        self._taste_cum = [list(accumulate(row)) for row in self.taste.tolist()]
        self._taste_max = self.taste.max(axis=1).tolist()

        # Songs: each belongs to one genre; popularity is Zipf within its genre.
        self.item_genre = np_rng.integers(0, len(GENRES), size=cfg.n_items).tolist()
        self._items_by_genre: list[list[int]] = [[] for _ in GENRES]
        for item_id, g in enumerate(self.item_genre):
            self._items_by_genre[g].append(item_id)
        self._item_cum_by_genre = [
            list(accumulate(_zipf_weights(len(items), cfg.item_skew))) if items else []
            for items in self._items_by_genre
        ]

        self._users: dict[int, _UserState] = {}

    # ---------- sampling helpers ----------
    def _pick(self, cum: list[float]) -> int:
        """Pick an index with probability proportional to its weight."""
        return bisect_left(cum, self.rng.random() * cum[-1])

    def _pick_item(self, user_id: int) -> int:
        genre = self._pick(self._taste_cum[user_id])
        items = self._items_by_genre[genre]
        if not items:  # only possible with a tiny catalogue
            return self.rng.randrange(self.cfg.n_items)
        return items[self._pick(self._item_cum_by_genre[genre])]

    def taste_match(self, user_id: int, item_id: int) -> float:
        """1.0 = the user's favourite genre; near 0 = a genre they almost never choose."""
        return self.taste[user_id][self.item_genre[item_id]] / self._taste_max[user_id]

    # ---------- the per-user state machine ----------
    def _end_song(self, st: _UserState) -> None:
        """After a skip, finish or rate: either end the session or queue the next song."""
        if self.rng.random() < self.cfg.session_end_prob:
            st.phase, st.session_id, st.item_id = "idle", None, None
        else:
            st.phase = "between"
            st.item_id = None  # chosen when the next PLAY happens

    def _step(self, user_id: int, st: _UserState) -> tuple[str, str, int, int | None]:
        """Advance one user by one action. Returns (action, session_id, item_id, rating)."""
        if st.phase == "idle":
            st.session_id = uuid.uuid4().hex[:12]
            st.phase = "between"

        if st.phase == "between":
            st.item_id = self._pick_item(user_id)
            st.phase = "playing"
            return Action.PLAY.value, st.session_id, st.item_id, None

        if st.phase == "paused":
            st.phase = "playing"
            return Action.PLAY.value, st.session_id, st.item_id, None  # resume

        session_id, item_id = st.session_id, st.item_id  # what this action is about
        r = self.rng.random()

        if st.phase == "playing":
            skip_prob = 0.10 + 0.60 * (1.0 - self.taste_match(user_id, item_id))
            if r < self.cfg.pause_prob:
                st.phase = "paused"
                return Action.PAUSE.value, session_id, item_id, None
            if r < self.cfg.pause_prob + skip_prob:
                self._end_song(st)
                return Action.SKIP.value, session_id, item_id, None
            st.phase = "finished"
            return Action.FINISH.value, session_id, item_id, None

        # phase == "finished": sometimes rate the song, otherwise just move on.
        if r < self.cfg.rate_prob:
            match = self.taste_match(user_id, item_id)
            rating = max(1, min(5, round(1 + 4 * match + self.rng.gauss(0, 0.7))))
            self._end_song(st)
            return Action.RATE.value, session_id, item_id, rating
        self._end_song(st)
        return self._step(user_id, st)  # moving on emits nothing, so take another step

    def next_event(self, now_ms: int) -> UserEvent:
        """Decide the next thing that happens, stamped with emit_time = now_ms."""
        user_id = self._pick(self._user_cum)
        st = self._users.setdefault(user_id, _UserState())
        action, session_id, item_id, rating = self._step(user_id, st)

        event_time = now_ms
        if self.cfg.late_fraction and self.rng.random() < self.cfg.late_fraction:
            # e.g. a phone that was offline: it happened earlier than it was sent
            event_time -= int(self.rng.uniform(self.cfg.late_min_s, self.cfg.late_max_s) * 1000)

        # Built through the validating constructor: if this simulation ever produces
        # an invalid event, it fails here, at the edge, instead of downstream.
        return UserEvent(
            user_id=user_id,
            item_id=item_id,
            genre=GENRES[self.item_genre[item_id]],
            action=action,
            rating=rating,
            session_id=session_id,
            event_time_ms=event_time,
            emit_time_ms=now_ms,
        )