# Apache Kafka and Flink: A practical conceptual guide

## 1. The big picture
Kafka is a distributed, durable event log. Producers write events; consumers read and process them. Kafka decouples these applications and retains events independently of reading.

Illustrative vehicle telemetry architecture (not a claim about Tesla's exact implementation):

```text
Sensors / ECU -> Producer -> Kafka -> Python consumer or Flink
                                            |
                                      Redis / database
```
A producer publishes voltage and current. A consumer computes power = voltage × current. Kafka stores and transports the readings, not the calculation.

## 2. Brokers, topics and partitions
A broker is a Kafka server process. Brokers usually run on separate machines or VMs, ideally in distinct failure domains. Multiple brokers on one laptop cannot protect against laptop failure.

A topic is a named stream belonging to the cluster. Its partitions are independent ordered append-only logs distributed across brokers. A broker may store partitions from many topics. Partition files reside on the broker's local or attached disk; RAM and the OS page cache accelerate access.

Partitioning distributes storage and processing load. Replication copies data for fault tolerance.

## 3. Replication and failover
Example with replication factor three:

| Partition | B0 | B1 | B2 |
|---|---|---|---|
| P0 | Leader | Follower | Follower |
| P1 | Follower | Leader | Follower |
| P2 | Follower | Follower | Leader |

Leadership belongs to a partition, not an entire broker. Followers continuously fetch records from the leader and store copies on their own disks. If B0 fails, an eligible in-sync follower can become P0's leader, assuming cluster coordination is available. Clients discover the new leader. B0 catches up on return. Whether writes continue depends on acknowledgment and minimum in-sync replica settings.

## 4. Keys, ordering and IDs
Producers specify the topic name and optionally a message key. Multiple producers can write to the same topic. Under ordinary key-based partitioning, the same key routes to the same partition while the partition count and routing remain stable.

A vehicle ID is a useful key: all events for that vehicle normally go to the same partition. Different vehicle IDs can share that partition. Kafka guarantees log order within a partition, not global order or necessarily timestamp order. Consumers of different partitions do not wait for each other.

An event ID identifies an individual logical event and is typically supplied by the application. A key can repeat. An offset identifies a record's position within its partition. Topic, partition and offset together identify a stored record within that topic's lifetime.

## 5. Consumer groups and parallelism
A consumer instance is a running copy of an application, for example a Python process in a Docker container. The group ID is a consumer-side team name, not a producer setting or output destination.

```text
Kafka topic               Group: recommendations
P0 ---------------------> C1
P1 ---------------------> C2
P2 ---------------------> C3

Same topic                Group: analytics
P0, P1, P2 -------------> A1
```
Within a conventional consumer group, each partition is assigned to at most one consumer at a time. A consumer may read multiple partitions. Different groups independently read the same topic. Partitions never move into the consumer: clients fetch records over the network. The consumer's code determines where processed output goes.

Three partitions and three consumers can process in parallel. A fourth consumer is normally idle unless more partitions are available.

## 6. Offsets and commits
Each partition has its own offsets, normally starting at zero when created. There is no topic-wide offset. A committed offset is the next position a group should resume from, stored independently for each group and partition.

If C1 processes P0 offset 7 successfully, it can commit offset 8. Fetching does not itself mark a record processed. Automatic commits are periodic; manual commits allow the application to coordinate commits with successful processing.

Reading does not delete records. To replay retained history, use a new group configured to start at the earliest available offset, or reset an existing group's offsets while it is inactive. Earliest available need not be zero.

## 7. Rebalancing and continuous operation
If C3 crashes, Kafka can reassign its partition to C1 or C2. With three partitions and two consumers, one gets two whole partitions and the other gets one. A partition is not split in half between consumers in the same group.

Producers and consumers operate continuously. Consumers fetch batches; they do not extract whole partitions first. Adding P3 while consumers are active can trigger reassignment without waiting for all old records to be consumed. There may be a temporary pause during reassignment. Increasing partition count can change key routing and disrupt ordering for related events.

## 8. Retention and replay
Time- or size-based retention removes eligible old log segments regardless of whether consumers have read them. A consumer can replay only records still retained. If unread records expire, they cannot be recovered from that topic.

Log compaction instead eventually removes older values for each exact key, retaining the latest value (unless deleted using a tombstone). It is asynchronous, not one deletion per hour or immediate replacement.

Example: vehicle A reports 40, 42 and 45 degrees; vehicle B reports 30 and 32. After compaction, A's latest value is 45 and B's is 32, even if both keys share a partition. Compaction and time-based deletion can also be combined.

## 9. Producer acknowledgments and replication
The broker responds to produce requests according to the producer's acks setting:
- acks=0: no broker acknowledgment requested.
- acks=1: leader acknowledges its local append.
- acks=all: leader waits for all current in-sync replicas, subject to min.insync.replicas.

ISR means in-sync replicas. For example, replication factor three with min.insync.replicas two and acks=all can tolerate one replica becoming unavailable while retaining a two-replica write requirement. Acknowledgment does not necessarily mean every record has been individually fsynced to disk.

## 10. Producer idempotence
If a write succeeds but its acknowledgment is lost, the producer may retry. With idempotence enabled, Kafka uses internal producer identity, epoch and per-partition sequence numbers to recognize retry duplicates. The broker can acknowledge a retry without appending it again.

This is different from an application event ID. It does not deduplicate independent submissions of the same business event.

## 11. Consumer delivery guarantees
Consider a consumer reading offset 100 and updating Redis.
- At-most-once: commit before processing; a crash can skip unfinished work.
- At-least-once: process before committing; a crash between the two can cause replay.
- Exactly-once: each logical effect is applied once within the defined system boundary, requiring appropriate coordination.

Idempotency makes repeating an operation safe. Setting battery temperature to 45 twice can leave the same result, assuming no newer update is overwritten. Incrementing an overheating counter twice is not safe. Use a unique event ID and atomically check and record deduplication together with the Redis update. Retain deduplication state for the necessary replay window. Kafka transactions can coordinate Kafka-to-Kafka outputs and offsets; they do not automatically make arbitrary external database writes exactly-once.

## 12. Consumer lag
Lag is approximately the partition's log-end offset minus the group's committed offset. If the end is 1000 and the committed offset is 800, lag is 200 offset positions. This is not always an exact record count, especially with compaction.

Lag is a metric, not an automatic action. Monitoring or autoscaling systems may respond. Causes include slow processing, failures, traffic spikes, skewed keys and insufficient parallelism. Investigate bottlenecks before adding consumers; parallelism is limited by partition count. Excessive lag risks stale results and retention-related data loss.

## 13. Flink: the computation layer
Flink is a distributed stream-processing engine, not a storage broker. A Python consumer can easily calculate power from voltage and current. Flink becomes useful when processing requires large-scale parallelism, state, time windows, joins and failure recovery.

```text
Kafka -> Flink source -> parallel operators -> sink
                JobManager coordinates
                TaskManagers execute tasks
```
Flink can consume Kafka records, calculate power, aggregate rolling metrics per vehicle and write results to Redis, another database or Kafka. If voltage and current arrive separately, match them by vehicle and appropriate event time before multiplying.

JobManager coordinates execution; TaskManagers execute parallel tasks. Checkpoints capture processing state and source progress for recovery. Exactly-once end-to-end behavior depends on the source, sink and configuration. PyFlink lets you express jobs in Python while Flink supplies the distributed runtime.

Redis is primarily a fast in-memory data store, not a replacement for Flink's processing runtime. For a simple project, Python can consume Kafka and update Redis directly.

## 14. Further production topics
The core concepts above are the ones discussed. Useful next steps are KRaft metadata coordination, serialization and schema evolution, batching/compression, security, monitoring and hands-on failure testing. These were not explored in depth in the discussion.
