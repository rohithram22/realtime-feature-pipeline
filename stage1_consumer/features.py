"""Per-user rolling features, computed incrementally. No Kafka in this file.

Each user gets a `UserWindow`: a short queue of 10-second "buckets", each one
holding counts for the events that happened in those 10 seconds. A new event
updates one bucket; buckets older than an hour fall off the front. Features are
read by adding up buckets, so memory per user is bounded (at most ~360 buckets)
no matter how active the user is.

Time here is EVENT time (when the user acted), not the time we processed it.
"""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass, field

BUCKET_MS = 10_000            # bucket width: features are accurate to ~10 seconds
SHORT_WINDOW_MS = 5 * 60_000  # "last 5 minutes"
LONG_WINDOW_MS = 60 * 60_000  # "last hour"


@dataclass
class Bucket:
    start_ms: int
    plays: int = 0
    skips: int = 0
    finishes: int = 0
    rating_sum: int = 0
    rating_count: int = 0
    genre_plays: Counter = field(default_factory=Counter)


class UserWindow:
    """All the state we keep for one user, plus running totals over the last hour."""

    def __init__(self) -> None:
        self.buckets: deque[Bucket] = deque()  # oldest on the left, newest on the right
        self.latest_event_ms = 0               # the window's "now" (newest event, or advanced by Flink)
        self.last_activity_ms = 0              # newest time this user actually did something
        self.last_emit_ms = 0                  # emit time of the event that last changed us
        # Running totals over everything currently in `buckets` (= the last hour).
        self.plays = self.skips = self.finishes = 0
        self.rating_sum = self.rating_count = 0
        self.genre_plays: Counter = Counter()

    # ---------- writing ----------
    def add(self, action: str, genre: str, rating: int | None, event_ms: int, emit_ms: int) -> str:
        """Fold one event into the window. Returns 'ok', 'late' or 'too_late'."""
        if self.latest_event_ms and event_ms <= self.latest_event_ms - LONG_WINDOW_MS:
            return "too_late"  # older than anything we still keep: it can't count
        status = "late" if event_ms < self.latest_event_ms else "ok"

        bucket = self._bucket_for(event_ms - event_ms % BUCKET_MS)
        if action == "play":
            bucket.plays += 1
            bucket.genre_plays[genre] += 1
            self.plays += 1
            self.genre_plays[genre] += 1
        elif action == "skip":
            bucket.skips += 1
            self.skips += 1
        elif action == "finish":
            bucket.finishes += 1
            self.finishes += 1
        elif action == "rate" and rating is not None:
            bucket.rating_sum += rating
            bucket.rating_count += 1
            self.rating_sum += rating
            self.rating_count += 1
        # "pause" changes no feature.

        self.latest_event_ms = max(self.latest_event_ms, event_ms)
        self.last_activity_ms = max(self.last_activity_ms, event_ms)
        self.last_emit_ms = emit_ms
        self._evict()
        return status

    def advance_to(self, now_ms: int) -> None:
        """Slide the window forward to now_ms with no new event (Stage 2's timers use this),
        so a quiet user's counts drop as their old buckets fall out of the window."""
        if now_ms > self.latest_event_ms:
            self.latest_event_ms = now_ms
            self._evict()

    def _bucket_for(self, start_ms: int) -> Bucket:
        """Find or create the bucket starting at start_ms, keeping buckets in time order."""
        if not self.buckets or start_ms > self.buckets[-1].start_ms:
            self.buckets.append(Bucket(start_ms))  # the common case: newest bucket
            return self.buckets[-1]
        # A late event: walk back from the newest bucket to find its place.
        for i in range(len(self.buckets) - 1, -1, -1):
            b = self.buckets[i]
            if b.start_ms == start_ms:
                return b
            if b.start_ms < start_ms:
                self.buckets.insert(i + 1, Bucket(start_ms))
                return self.buckets[i + 1]
        self.buckets.appendleft(Bucket(start_ms))
        return self.buckets[0]

    def _evict(self) -> None:
        """Drop buckets that ended more than an hour before the newest event."""
        cutoff = self.latest_event_ms - LONG_WINDOW_MS
        while self.buckets and self.buckets[0].start_ms + BUCKET_MS <= cutoff:
            old = self.buckets.popleft()
            self.plays -= old.plays
            self.skips -= old.skips
            self.finishes -= old.finishes
            self.rating_sum -= old.rating_sum
            self.rating_count -= old.rating_count
            self.genre_plays.subtract(old.genre_plays)
        # Counter.subtract can leave zero or negative-looking entries; tidy up.
        self.genre_plays = +self.genre_plays

    # ---------- reading ----------
    def features(self, user_id: int, computed_at_ms: int) -> dict:
        short_cutoff = self.latest_event_ms - SHORT_WINDOW_MS
        plays_5m = 0
        for b in reversed(self.buckets):  # newest first; stop once we pass 5 minutes
            if b.start_ms + BUCKET_MS <= short_cutoff:
                break
            plays_5m += b.plays

        endings = self.skips + self.finishes
        top_genre, top_plays = (self.genre_plays.most_common(1) or [(None, 0)])[0]
        return {
            "user_id": user_id,
            "plays_5m": plays_5m,
            "plays_1h": self.plays,
            "skips_1h": self.skips,
            "finishes_1h": self.finishes,
            "skip_rate_1h": round(self.skips / endings, 4) if endings else None,
            "avg_rating_1h": round(self.rating_sum / self.rating_count, 3) if self.rating_count else None,
            "top_genre_1h": top_genre,
            "top_genre_share_1h": round(top_plays / self.plays, 4) if self.plays else None,
            # Bookkeeping that the API and the latency measurement will need:
            "as_of_event_time_ms": self.latest_event_ms,  # features describe the hour before this
            "last_emit_time_ms": self.last_emit_ms,       # start of the latency clock
            "computed_at_ms": computed_at_ms,
        }


class FeatureState:
    """Windows for every user this consumer has seen."""

    def __init__(self) -> None:
        self.users: dict[int, UserWindow] = {}
        self.counts: Counter = Counter()  # ok / late / too_late

    def apply(self, event: dict) -> str:
        window = self.users.get(event["user_id"])
        if window is None:
            window = self.users[event["user_id"]] = UserWindow()
        status = window.add(
            event["action"], event["genre"], event.get("rating"),
            event["event_time_ms"], event["emit_time_ms"],
        )
        self.counts[status] += 1
        return status

    def features(self, user_id: int, computed_at_ms: int) -> dict:
        return self.users[user_id].features(user_id, computed_at_ms)