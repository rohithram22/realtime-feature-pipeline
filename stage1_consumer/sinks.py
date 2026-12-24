"""Where computed features go.

The consumer doesn't care where features end up; it hands each batch of updated
users to a "sink". Step 5 uses MemorySink (keep them in a dict, so we can look
at them). Step 6 adds a RedisSink with the same two methods.
"""
from __future__ import annotations

from typing import Protocol


class FeatureSink(Protocol):
    def write(self, features_by_user: dict[int, dict]) -> None:
        """Store the latest features for each user in the batch."""

    def close(self) -> None:
        """Flush and release resources."""


class MemorySink:
    """Keeps the most recent features per user in memory."""

    def __init__(self) -> None:
        self.latest: dict[int, dict] = {}
        self.writes = 0

    def write(self, features_by_user: dict[int, dict]) -> None:
        self.latest.update(features_by_user)
        self.writes += len(features_by_user)

    def close(self) -> None:
        pass