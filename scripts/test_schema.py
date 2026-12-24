import orjson
import pytest
from pydantic import ValidationError

from common.schema import SCHEMA_VERSION, UserEvent, decode, encode, key_for, now_ms


def make(**overrides) -> UserEvent:
    fields = dict(
        user_id=42, item_id=9001, genre="rock", action="play",
        session_id="s-1", event_time_ms=now_ms(), emit_time_ms=now_ms(),
    )
    fields.update(overrides)
    return UserEvent(**fields)


def test_roundtrip_preserves_event():
    event = make()
    assert decode(encode(event)) == event


def test_defaults_are_filled_in():
    event = make()
    assert event.schema_version == SCHEMA_VERSION
    assert len(event.event_id) == 32  # uuid4 hex


def test_rate_requires_rating():
    with pytest.raises(ValidationError):
        make(action="rate")


def test_rating_must_be_1_to_5():
    with pytest.raises(ValidationError):
        make(action="rate", rating=6)


def test_non_rate_event_rejects_rating():
    with pytest.raises(ValidationError):
        make(action="skip", rating=3)


def test_unknown_action_rejected():
    with pytest.raises(ValidationError):
        make(action="teleport")


def test_unknown_fields_are_ignored_for_forward_compatibility():
    raw = orjson.loads(encode(make()))
    raw["device"] = "ios"  # a field a future producer might add
    event = decode(orjson.dumps(raw))
    assert not hasattr(event, "device")


def test_events_are_immutable():
    event = make()
    with pytest.raises(ValidationError):
        event.user_id = 7


def test_key_is_user_id_bytes():
    assert key_for(42) == b"42"


def test_none_rating_is_not_serialized():
    assert b"rating" not in encode(make())