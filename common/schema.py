"""The event contract: what one user interaction looks like on the wire.

Every producer and consumer imports this module, so there is exactly one
definition of a valid event in the whole project.
"""
from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Optional

import orjson
from pydantic import BaseModel, ConfigDict, Field, model_validator

SCHEMA_VERSION = 1


class Action(str, Enum):
    PLAY = "play"
    PAUSE = "pause"
    SKIP = "skip"
    FINISH = "finish"
    RATE = "rate"


class Genre(str, Enum):
    POP = "pop"
    ROCK = "rock"
    HIPHOP = "hiphop"
    ELECTRONIC = "electronic"
    JAZZ = "jazz"
    CLASSICAL = "classical"
    COUNTRY = "country"
    RNB = "rnb"
    INDIE = "indie"
    LATIN = "latin"


class UserEvent(BaseModel):
    # extra="ignore": unknown fields from a NEWER producer are dropped instead of
    # rejected, so old consumers keep working when the schema grows
    # (forward compatibility). frozen=True: events are immutable facts.
    model_config = ConfigDict(extra="ignore", frozen=True, use_enum_values=True)

    schema_version: int = Field(default=SCHEMA_VERSION, ge=1)
    event_id: str = Field(default_factory=lambda: uuid.uuid4().hex)  # for de-duplication
    user_id: int = Field(ge=0)       # also the Kafka message key
    item_id: int = Field(ge=0)
    genre: Genre
    action: Action
    rating: Optional[int] = Field(default=None, ge=1, le=5)
    session_id: str
    event_time_ms: int = Field(gt=0)  # when the user did it (can be late / out of order)
    emit_time_ms: int = Field(gt=0)   # when the generator sent it (start of latency clock)

    @model_validator(mode="after")
    def _rating_only_for_rate(self) -> "UserEvent":
        if self.action == Action.RATE.value and self.rating is None:
            raise ValueError("'rate' events must include a rating from 1 to 5")
        if self.action != Action.RATE.value and self.rating is not None:
            raise ValueError("only 'rate' events may include a rating")
        return self


def now_ms() -> int:
    """Wall-clock time in epoch milliseconds."""
    return time.time_ns() // 1_000_000


def key_for(user_id: int) -> bytes:
    """Kafka message key. Same user -> same partition -> per-user ordering."""
    return str(user_id).encode()


def encode(event: UserEvent) -> bytes:
    """Serialize an event to compact JSON bytes for Kafka."""
    return orjson.dumps(event.model_dump(exclude_none=True))


def decode(raw: bytes) -> UserEvent:
    """Parse AND validate. Raises pydantic.ValidationError on a bad event."""
    return UserEvent.model_validate_json(raw)


def decode_fast(raw: bytes) -> dict:
    """Parse only, no validation. For hot paths that trust the producer."""
    return orjson.loads(raw)