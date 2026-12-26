"""Event-time decisions for Stage 2, kept free of Flink imports so they're easy to test."""
from stage1_consumer.features import BUCKET_MS, LONG_WINDOW_MS

REFRESH_MS = 60_000  # while a user is quiet, slide their window forward once a minute


def next_refresh(event_ms: int) -> int:
    """The next whole minute after event_ms. Rounding means a busy user registers at most
    one refresh timer per minute (Flink keeps only one timer per key and timestamp)."""
    return (event_ms // REFRESH_MS + 1) * REFRESH_MS


def refresh_action(last_activity_ms: int, timer_ms: int) -> str:
    """'expire' once the user's last activity has left the 1-hour window, else 'refresh'."""
    if timer_ms >= last_activity_ms + LONG_WINDOW_MS + BUCKET_MS:
        return "expire"
    return "refresh"


def lateness(event_ms: int, watermark_ms: int) -> str:
    """'on_time', 'late' (behind the watermark but still inside the hour: counted),
    or 'too_late' (so old it can no longer affect any window: sent aside)."""
    if watermark_ms <= 0 or event_ms >= watermark_ms:
        return "on_time"
    if event_ms <= watermark_ms - LONG_WINDOW_MS:
        return "too_late"
    return "late"