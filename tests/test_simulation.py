from collections import Counter

from common.schema import UserEvent, decode, encode, now_ms
from generator.simulation import SimConfig, Simulation

N = 20_000


def run(cfg: SimConfig | None = None, n: int = N) -> tuple[Simulation, list[UserEvent]]:
    sim = Simulation(cfg or SimConfig())
    return sim, [sim.next_event(now_ms()) for _ in range(n)]


def test_every_event_is_valid_and_survives_a_round_trip():
    _, events = run(n=2_000)
    for e in events:
        assert decode(encode(e)) == e


def test_same_seed_gives_the_same_behaviour():
    _, a = run(SimConfig(seed=7), n=2_000)
    _, b = run(SimConfig(seed=7), n=2_000)
    shape = lambda evs: [(e.user_id, e.action, e.item_id, e.rating) for e in evs]
    assert shape(a) == shape(b)


def test_actions_follow_a_believable_order():
    """pause/skip/finish must follow a play of the same song; rate must follow a finish."""
    _, events = run()
    last: dict[int, UserEvent] = {}
    for e in events:
        prev = last.get(e.user_id)
        if e.action in ("pause", "skip", "finish"):
            assert prev is not None and prev.action == "play" and prev.item_id == e.item_id
        if e.action == "rate":
            assert prev is not None and prev.action == "finish" and prev.item_id == e.item_id
        last[e.user_id] = e


def test_a_few_users_dominate_activity():
    _, events = run()
    counts = Counter(e.user_id for e in events)
    top_1_percent = sum(c for _, c in counts.most_common(50))  # 1% of 5,000 users
    assert top_1_percent / N > 0.25


def test_users_skip_genres_they_dislike_more_often():
    sim, events = run()
    skips = {True: [0, 0], False: [0, 0]}  # liked? -> [skips, songs ended]
    for e in events:
        if e.action in ("skip", "finish"):
            liked = sim.taste_match(e.user_id, e.item_id) > 0.5
            skips[liked][0] += e.action == "skip"
            skips[liked][1] += 1
    liked_rate = skips[True][0] / skips[True][1]
    disliked_rate = skips[False][0] / skips[False][1]
    assert disliked_rate > liked_rate + 0.2


def test_late_events_have_event_time_before_emit_time():
    _, events = run(SimConfig(late_fraction=0.5), n=2_000)
    late = [e for e in events if e.event_time_ms < e.emit_time_ms]
    assert 0.4 < len(late) / len(events) < 0.6
    assert all(5_000 <= e.emit_time_ms - e.event_time_ms <= 120_000 for e in late)


def test_no_late_events_by_default():
    _, events = run(n=2_000)
    assert all(e.event_time_ms == e.emit_time_ms for e in events)