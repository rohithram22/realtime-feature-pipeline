"""Step 3 demo: how keys pick partitions, and what ordering Kafka guarantees.

Uses a throwaway topic and deletes it afterwards, so `user-events` stays clean.
Run from the repo root:  python -m scripts.partition_demo
"""
import time
from collections import defaultdict

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from common.config import KAFKA_BOOTSTRAP, PARTITIONER

TOPIC = "partition-demo"
USERS = [101, 202, 303, 404, 505, 606]
EVENTS_PER_USER = 4

# Every message value is "<round>:<user>:<seq>", e.g. "keyed:101:2".
Delivery = tuple[str, int, int]  # (value, partition, offset)


def user_of(value: str) -> str:
    return value.split(":")[1]


def create_topic(admin: AdminClient) -> None:
    if TOPIC in admin.list_topics(timeout=10).topics:
        delete_topic(admin)
    admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])[TOPIC].result()
    time.sleep(1)  # let the new partitions elect a leader


def delete_topic(admin: AdminClient) -> None:
    admin.delete_topics([TOPIC])[TOPIC].result()
    time.sleep(1)


def produce(round_name: str, partitioner: str, keyed: bool = True) -> list[Delivery]:
    """Send EVENTS_PER_USER events per user and return Kafka's delivery reports."""
    delivered: list[Delivery] = []

    def on_delivery(err, msg):
        if err:
            raise KafkaException(err)
        delivered.append((msg.value().decode(), msg.partition(), msg.offset()))

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "partitioner": partitioner})
    for seq in range(EVENTS_PER_USER):
        for user in USERS:
            producer.produce(
                TOPIC,
                key=str(user) if keyed else None,
                value=f"{round_name}:{user}:{seq}",
                on_delivery=on_delivery,
            )
    producer.flush(10)
    return delivered


def in_send_order(rows: list[Delivery], by_offset: bool = True) -> bool:
    """Within each (partition, user), do sequence numbers rise?

    by_offset=True checks the order stored in the log; by_offset=False checks
    the order in which `rows` arrived (what a consumer actually saw).
    """
    if by_offset:
        rows = sorted(rows, key=lambda r: (r[1], r[2]))
    per_key = defaultdict(list)
    for value, partition, _offset in rows:
        per_key[(partition, user_of(value))].append(int(value.split(":")[2]))
    return all(seqs == sorted(seqs) for seqs in per_key.values())


def section_1_keys_pick_partitions() -> None:
    print("\n1) SAME KEY -> SAME PARTITION, IN ORDER  (partitioner = murmur2_random)")
    rows = produce("keyed", PARTITIONER)
    by_user = defaultdict(set)
    for value, partition, _ in rows:
        by_user[user_of(value)].add(partition)
    for user, parts in sorted(by_user.items()):
        print(f"   user {user}: partition(s) {sorted(parts)}")
    print(f"   {'OK' if all(len(p) == 1 for p in by_user.values()) else 'FAIL'}: "
          "every user stayed on exactly one partition")
    print(f"   {'OK' if in_send_order(rows) else 'FAIL'}: "
          "each user's events were stored in the order they were sent")


def section_2_partitioners_disagree() -> None:
    print("\n2) DIFFERENT HASH FUNCTION -> DIFFERENT PARTITION  (the Java/Python gotcha)")
    murmur = {user_of(v): p for v, p, _ in produce("murmur", "murmur2_random")}
    crc = {user_of(v): p for v, p, _ in produce("crc", "consistent_random")}
    print("   user   murmur2 (Java/Flink default)   crc32 (librdkafka default)")
    for user in sorted(murmur):
        flag = "" if murmur[user] == crc[user] else "   <- differs"
        print(f"   {user}    partition {murmur[user]}                    partition {crc[user]}{flag}")


def section_3_no_key() -> None:
    print("\n3) NO KEY -> THE CLIENT PICKS ANY PARTITION")
    by_user = defaultdict(set)
    for value, partition, _ in produce("unkeyed", PARTITIONER, keyed=False):
        by_user[user_of(value)].add(partition)
    for user, parts in sorted(by_user.items()):
        print(f"   user {user}: partition(s) {sorted(parts)}")
    print("   With no key, librdkafka sends a batch to one partition, then moves on")
    print("   ('sticky' partitioning). Nothing ties a user to a partition, so there is")
    print("   no per-user ordering guarantee.")


def section_4_consumer_view() -> None:
    print("\n4) WHAT A CONSUMER SEES: PER-PARTITION ORDER, NO GLOBAL ORDER")
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"demo-{time.time_ns()}",  # new group -> no saved offsets
        "auto.offset.reset": "earliest",       # ...so start from the beginning
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    expected = 4 * len(USERS) * EVENTS_PER_USER  # sections 1-3 produced 4 rounds
    seen: list[Delivery] = []
    deadline = time.time() + 20
    while time.time() < deadline and len(seen) < expected:
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        seen.append((msg.value().decode(), msg.partition(), msg.offset()))
    consumer.close()

    print(f"   read {len(seen)}/{expected} messages. The first 12, in arrival order:")
    for value, partition, offset in seen[:12]:
        print(f"   partition {partition}  offset {offset:>2}  {value}")
    keyed = [row for row in seen if row[0].startswith("keyed:")]
    print(f"   {'OK' if in_send_order(keyed, by_offset=False) else 'FAIL'}: "
          "the consumer saw each user's events in send order")
    print("   Messages from different partitions interleave: order exists only per partition.")


def main() -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    create_topic(admin)
    try:
        section_1_keys_pick_partitions()
        section_2_partitioners_disagree()
        section_3_no_key()
        section_4_consumer_view()
    finally:
        delete_topic(admin)
        print(f"\ncleaned up: deleted topic '{TOPIC}'")


if __name__ == "__main__":
    main()