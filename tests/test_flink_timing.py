from stage1_consumer.features import BUCKET_MS, LONG_WINDOW_MS
from stage2_flink.timing import REFRESH_MS, lateness, next_refresh, refresh_action

MIN = 60_000
T0 = 1_800_000_000_000  # a whole minute


def test_refresh_timers_land_on_the_next_whole_minute():
    assert next_refresh(T0) == T0 + MIN
    assert next_refresh(T0 + 59_999) == T0 + MIN
    assert next_refresh(T0 + 1) == next_refresh(T0 + 30_000)  # one timer per minute


def test_quiet_users_are_refreshed_then_expired_after_the_hour():
    assert refresh_action(T0, T0 + 5 * MIN) == "refresh"
    assert refresh_action(T0, T0 + LONG_WINDOW_MS) == "refresh"
    assert refresh_action(T0, T0 + LONG_WINDOW_MS + BUCKET_MS) == "expire"


def test_lateness_relative_to_the_watermark():
    wm = T0 + 10 * MIN
    assert lateness(wm + 1, wm) == "on_time"
    assert lateness(wm - 30_000, wm) == "late"
    assert lateness(wm - LONG_WINDOW_MS, wm) == "too_late"
    assert lateness(T0, -2**63) == "on_time"  # no watermark yet
    assert REFRESH_MS == MIN