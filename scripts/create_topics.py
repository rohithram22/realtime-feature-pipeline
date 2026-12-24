"""Create the project's topics (safe to re-run) and print how Kafka laid them out.

Run from the repo root:  python -m scripts.create_topics
"""
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from common.config import DLQ_TOPIC, EVENTS_PARTITIONS, EVENTS_TOPIC, KAFKA_BOOTSTRAP

DAY_MS = 24 * 60 * 60 * 1000

TOPICS = [
    NewTopic(
        EVENTS_TOPIC,
        num_partitions=EVENTS_PARTITIONS,  # = max parallel consumers in one group
        replication_factor=1,              # single broker; production would use 3
        config={
            "cleanup.policy": "delete",            # drop old segments (not compaction)
            "retention.ms": str(DAY_MS),           # keep 24h: enough to replay
            "message.timestamp.type": "CreateTime" # keep the producer's timestamp
        },
    ),
    NewTopic(
        DLQ_TOPIC,
        num_partitions=1,                  # low volume; order is all that matters
        replication_factor=1,
        config={"cleanup.policy": "delete", "retention.ms": str(7 * DAY_MS)},
    ),
]

SHOW_CONFIGS = ("cleanup.policy", "retention.ms", "segment.bytes", "message.timestamp.type")


def main() -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    existing = admin.list_topics(timeout=10).topics

    to_create = [t for t in TOPICS if t.topic not in existing]
    for t in TOPICS:
        if t.topic in existing:
            print(f"exists   {t.topic}")
    if to_create:
        for name, future in admin.create_topics(to_create).items():
            future.result()  # raises KafkaException on failure
            print(f"created  {name}")

    # Describe what Kafka actually did: partitions, leaders, replicas, configs.
    metadata = admin.list_topics(timeout=10)
    for t in TOPICS:
        print(f"\n== {t.topic} ==")
        for pid, p in sorted(metadata.topics[t.topic].partitions.items()):
            print(f"  partition {pid}: leader=broker {p.leader}  replicas={p.replicas}  in-sync={p.isrs}")

        resource = ConfigResource("topic", t.topic)
        entries = admin.describe_configs([resource])[resource].result()
        for key in SHOW_CONFIGS:
            print(f"  {key} = {entries[key].value}")


if __name__ == "__main__":
    main()