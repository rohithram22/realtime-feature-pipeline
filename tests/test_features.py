import random
from collections import Counter

from stage1_consumer.features import BUCKET_MS, LONG_WINDOW_MS, FeatureState, UserWindow

T0 = 1_800_000_000_000  # an arbitrary epoch-ms starting point, aligned to a bucket
MIN = 60_000


def add(w: UserWindow, action: str, t: int, genre: str = "rock", rating: int | None = None) -> str:
    return w.add(action, genre, rating, t, t)


def test_counts_plays_skips_and_finishes():
    w = UserWindow()
    add(w, "play", T0)
    add(w, "skip", T0 + 1_000)
    add(w, "play", T0 + 2_000)
    add(w, "finish", T0 + 3_000)
    f = w.features(1, T0)
    assert (f["plays_1h"], f["skips_1h"], f["finishes_1h"]) == (2, 1, 1)
    assert f["skip_rate_1h"] == 0.5


def test_plays_5m_only_counts_the_last_five_minutes():
    w = UserWindow()
    add(w, "play", T0)                # will be 10 minutes old
    add(w, "play", T0 + 8 * MIN)      # 2 minutes old
    add(w, "play", T0 + 10 * MIN)     # the newest event
    f = w.features(1, T0)
    assert f["plays_5m"] == 2
    assert f["plays_1h"] == 3


def test_events_older_than_an_hour_fall_out_of_the_window():
    w = UserWindow()
    add(w, "play", T0, genre="jazz")
    add(w, "play", T0 + 61 * MIN, genre="rock")
    f = w.features(1, T0)
    assert f["plays_1h"] == 1
    assert f["top_genre_1h"] == "rock"
    assert len(w.buckets) == 1


def test_top_genre_and_share():
    w = UserWindow()
    for i, g in enumerate(["rock", "rock", "rock", "jazz"]):
        add(w, "play", T0 + i * 1_000, genre=g)
    f = w.features(1, T0)
    assert f["top_genre_1h"] == "rock"
    assert f["top_genre_share_1h"] == 0.75


def test_average_rating():
    w = UserWindow()
    add(w, "rate", T0, rating=5)
    add(w, "rate", T0 + 1_000, rating=2)
    assert w.features(1, T0)["avg_rating_1h"] == 3.5


def test_no_endings_means_skip_rate_is_unknown_not_zero():
    w = UserWindow()
    add(w, "play", T0)
    assert w.features(1, T0)["skip_rate_1h"] is None


def test_late_event_inside_the_window_is_counted_in_the_right_bucket():
    w = UserWindow()
    add(w, "play", T0 + 10 * MIN)
    assert add(w, "play", T0 + 2 * MIN) == "late"
    assert w.features(1, T0)["plays_1h"] == 2
    starts = [b.start_ms for b in w.buckets]
    assert starts == sorted(starts)  # still in time order


def test_event_older_than_the_window_is_dropped():
    w = UserWindow()
    add(w, "play", T0 + 2 * LONG_WINDOW_MS)
    assert add(w, "play", T0) == "too_late"
    assert w.features(1, T0)["plays_1h"] == 1


def test_memory_stays_bounded_for_a_very_active_user():
    w = UserWindow()
    for i in range(50_000):  # one event every 200 ms for ~2.8 hours
        add(w, "play", T0 + i * 200)
    assert len(w.buckets) <= LONG_WINDOW_MS // BUCKET_MS + 1
    assert w.plays == sum(b.plays for b in w.buckets)


def test_running_totals_always_match_the_buckets():
    """The incremental totals must equal a from-scratch recount, even with late events."""
    rng = random.Random(0)
    w = UserWindow()
    t = T0
    for _ in range(5_000):
        t += rng.randint(0, 5_000)
        when = t - rng.randint(0, 20 * MIN) if rng.random() < 0.1 else t
        w.add(rng.choice(["play", "skip", "finish", "pause", "rate"]),
              rng.choice(["rock", "jazz", "pop"]), rng.randint(1, 5), when, t)
    assert w.plays == sum(b.plays for b in w.buckets)
    assert w.skips == sum(b.skips for b in w.buckets)
    assert w.finishes == sum(b.finishes for b in w.buckets)
    assert w.rating_count == sum(b.rating_count for b in w.buckets)
    recount = sum((b.genre_plays for b in w.buckets), start=Counter())
    assert w.genre_plays == +recount


def test_feature_state_tracks_users_separately():
    s = FeatureState()
    base = dict(genre="rock", rating=None, event_time_ms=T0, emit_time_ms=T0)
    s.apply({**base, "user_id": 1, "action": "play"})
    s.apply({**base, "user_id": 2, "action": "skip"})
    assert s.features(1, T0)["plays_1h"] == 1
    assert s.features(2, T0)["skips_1h"] == 1
    assert s.counts["ok"] == 2


def test_advance_to_slides_the_window_for_a_quiet_user():
    w = UserWindow()
    add(w, "play", T0)
    add(w, "play", T0 + 1 * MIN)
    w.advance_to(T0 + 8 * MIN)  # 7 quiet minutes later
    f = w.features(1, T0)
    assert f["plays_5m"] == 0       # nothing in the last 5 minutes any more
    assert f["plays_1h"] == 2       # still inside the hour
    assert f["as_of_event_time_ms"] == T0 + 8 * MIN
    assert w.last_activity_ms == T0 + 1 * MIN
    w.advance_to(T0 + 62 * MIN)
    assert w.features(1, T0)["plays_1h"] == 0
    assert len(w.buckets) == 0


def test_advance_to_never_moves_backwards():
    w = UserWindow()
    add(w, "play", T0 + 10 * MIN)
    w.advance_to(T0)
    assert w.latest_event_ms == T0 + 10 * MIN    