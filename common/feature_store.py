"""How features are laid out in Redis. The writer (consumer) and the reader (API)
both import this file, so they can never disagree about key names or types.

Layout: one Redis hash per user.
    key:    features:v1:user:<user_id>
    fields: plays_5m, plays_1h, skip_rate_1h, top_genre_1h, ...   (all stored as strings)

Redis stores every hash value as a string, so this module also converts values
on the way in (to_redis) and back out (from_redis).
"""
from __future__ import annotations

FEATURE_VERSION = "v1"  # bump when feature definitions change, so old and new never mix
KEY_PREFIX = f"features:{FEATURE_VERSION}:user:"
TTL_SECONDS = 2 * 60 * 60  # a user idle for 2 hours disappears (longer than our 1h window)

# Field name -> type used when reading back. The single source of truth for the schema.
FIELD_TYPES: dict[str, type] = {
    "user_id": int,
    "plays_5m": int,
    "plays_1h": int,
    "skips_1h": int,
    "finishes_1h": int,
    "skip_rate_1h": float,
    "avg_rating_1h": float,
    "top_genre_1h": str,
    "top_genre_share_1h": float,
    "as_of_event_time_ms": int,
    "last_emit_time_ms": int,
    "computed_at_ms": int,
}


def key_for(user_id: int) -> str:
    return f"{KEY_PREFIX}{user_id}"


def to_redis(features: dict) -> dict[str, str]:
    """Python values -> strings. None becomes "" so the whole record is one HSET."""
    return {name: "" if features.get(name) is None else str(features[name]) for name in FIELD_TYPES}


def from_redis(raw: dict[str, str]) -> dict:
    """Strings -> Python values. "" becomes None. Unknown fields are ignored."""
    out: dict = {}
    for name, typ in FIELD_TYPES.items():
        value = raw.get(name, "")
        out[name] = None if value == "" else typ(value)
    return out