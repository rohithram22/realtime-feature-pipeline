"""Central configuration. Every script imports from here so names never drift.

Each value can be overridden with an environment variable, e.g.
    EVENTS_TOPIC=user-events-test python -m generator.produce
"""
import os

# --- Kafka ---
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
EVENTS_TOPIC = os.getenv("EVENTS_TOPIC", "user-events")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "user-events-dlq")  # dead-letter queue for bad events
EVENTS_PARTITIONS = int(os.getenv("EVENTS_PARTITIONS", "3"))

# librdkafka's default partitioner hashes keys with CRC32, but Java clients
# (and therefore Flink) use murmur2. Using murmur2 here means Python and Java
# producers send the same key to the same partition.
PARTITIONER = "murmur2_random"

# --- Redis ---
REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))  # the Flink self-test uses db 1 to stay out of the way