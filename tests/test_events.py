import pytest

from common.events import (
    EVENT_TYPES, INVALID_KINDS, EventFactory, EventValidationError, parse_event, serialize_event,
)


def test_factory_events_are_valid():
    factory = EventFactory(seed=1)
    for _ in range(1000):
        event = factory.create_event()
        assert parse_event(serialize_event(event)) == event


def test_all_event_types_are_generated():
    factory = EventFactory(seed=42)
    seen = {factory.create_event()["event_type"] for _ in range(2000)}
    assert seen == set(EVENT_TYPES)


def test_same_seed_gives_same_sequence():
    def signature(seed):
        f = EventFactory(seed=seed)
        events = (f.create_event() for _ in range(50))
        return [(e["event_type"], e["user_id"], e["service"], e["details"]) for e in events]

    assert signature(7) == signature(7)
    assert signature(7) != signature(8)


def test_event_ids_are_unique_even_with_same_seed():
    ids = {EventFactory(seed=5).create_event()["event_id"] for _ in range(200)}
    assert len(ids) == 200


def test_payment_success_has_positive_amount():
    factory = EventFactory(seed=3)
    for _ in range(1000):
        event = factory.create_event()
        if event["event_type"] == "payment_success":
            assert event["details"]["amount"] > 0
            return
    pytest.fail("no payment_success event generated")


def test_message_key_is_user_id():
    message = EventFactory(seed=2).next_message()
    assert message.invalid_kind is None
    event = parse_event(message.value)
    assert message.key == event["user_id"].encode("utf-8")


MUTATIONS = {
    "missing_user_id": lambda e: e.pop("user_id"),
    "unknown_event_type": lambda e: e.update(event_type="teleport"),
    "bad_timestamp": lambda e: e.update(timestamp="yesterday"),
    "naive_timestamp": lambda e: e.update(timestamp="2026-11-30T10:00:00"),
    "bad_event_id": lambda e: e.update(event_id="not-a-uuid"),
    "bad_status": lambda e: e.update(status="maybe"),
    "details_not_object": lambda e: e.update(details="oops"),
}


@pytest.mark.parametrize("name", MUTATIONS)
def test_mutated_events_are_rejected(name):
    event = EventFactory(seed=1).create_event()
    MUTATIONS[name](event)
    with pytest.raises(EventValidationError):
        parse_event(serialize_event(event))


@pytest.mark.parametrize("payload", [b"", b"{not json", b"[1, 2, 3]"])
def test_unparseable_payloads_are_rejected(payload):
    with pytest.raises(EventValidationError):
        parse_event(payload)


def test_invalid_ratio_one_always_produces_invalid_messages():
    factory = EventFactory(seed=9, invalid_ratio=1.0)
    kinds = set()
    for _ in range(300):
        message = factory.next_message()
        kinds.add(message.invalid_kind)
        with pytest.raises(EventValidationError):
            parse_event(message.value)
    assert kinds == set(INVALID_KINDS)


def test_invalid_ratio_zero_never_produces_invalid_messages():
    factory = EventFactory(seed=9, invalid_ratio=0.0)
    assert all(factory.next_message().invalid_kind is None for _ in range(300))