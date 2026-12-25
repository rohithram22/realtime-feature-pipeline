import fakeredis

from failure_lab.delivery_demo import apply_exactly_once, count_key, offset_key

MODE = "exactly-once"


def test_a_batch_is_counted_once_even_if_applied_twice():
    client = fakeredis.FakeRedis(decode_responses=True)
    assert apply_exactly_once(client, MODE, partition=0, last_offset=199, n=200) is True
    # The worker crashed before it knew the write succeeded, restarted, and read
    # the same batch again: it must be recognised and skipped.
    assert apply_exactly_once(client, MODE, partition=0, last_offset=199, n=200) is False
    assert int(client.get(count_key(MODE))) == 200
    assert int(client.get(offset_key(MODE, 0))) == 199


def test_partitions_are_tracked_independently():
    client = fakeredis.FakeRedis(decode_responses=True)
    apply_exactly_once(client, MODE, 0, 99, 100)
    apply_exactly_once(client, MODE, 1, 49, 50)
    apply_exactly_once(client, MODE, 0, 199, 100)
    assert int(client.get(count_key(MODE))) == 250
    assert int(client.get(offset_key(MODE, 0))) == 199
    assert int(client.get(offset_key(MODE, 1))) == 49