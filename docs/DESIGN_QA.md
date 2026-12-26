# Design decisions and trade-offs

Why the pipeline is built the way it is, written as the questions a reviewer would ask. Numbers come from the benchmarks in [`results/`](../results/) and the experiments described in the [README](../README.md).

## Highlights

1. **Measured, not assumed.** End-to-end latency runs from the generator's *scheduled* send time to "readable in Redis", so a generator that falls behind cannot hide delay (coordinated omission). Stage 1 reaches p99 43 ms at 5,000 events/s.
2. **One feature definition, two engines.** Stage 1 and Stage 2 run the same `UserWindow` code, and a self-test shows they produce identical features (0 mismatches). That makes the engine comparison fair.
3. **A bottleneck found by experiment.** PyFlink missed the target. I ruled out checkpoints and timers one change at a time, used Flink's busy and backpressure metrics to locate the slow operator, and traced the cost to the Java↔Python boundary. Batching tuned for that boundary cut p99 from about 2 s to 690 ms.
4. **Delivery guarantees demonstrated.** With 13 crashes per mode on 100,000 events: at-most-once lost 2,600, at-least-once duplicated 2,600, and an idempotent transactional write landed exactly 100,000.
5. **Correct time handling.** Event time drives the windows. Watermarks let quiet users' features decay, late events are counted where they still matter, and events too old to matter go to a dead-letter topic instead of disappearing silently.
6. **Recovery by design.** Kafka is the source of truth. Redis has no persistence because it can be rebuilt. Stage 1 rebuilds by replay, and Stage 2 restores state and offsets together from a checkpoint.

---

## Kafka and partitioning

**Why is the topic keyed by `user_id`?**
All of a user's features depend on that user's events in order. Kafka only guarantees order within a partition, and the key decides the partition. Keying by user puts each user's events on one partition, in order, so a single consumer owns each user and can keep their window in memory without coordinating with anyone else. The trade-off is skew: a very active user makes their partition hotter. In testing, one heavy user pushed partition 0 to about 42% of the traffic.

**Why the murmur2 partitioner specifically?**
The Python client (librdkafka) defaults to a different hash (crc32) from the Java client (murmur2). Flink's Kafka connector is Java, so if the producer used crc32, the same user could map to different partitions depending on which client wrote the event. Setting `murmur2_random` in the producer makes Python and Java agree. A demo showed 4 of 6 sample users landing on different partitions under the two hashes.

**Why three partitions?**
Partitions are the unit of parallelism: a consumer group can have at most one active consumer per partition. Three is enough to show rebalancing and per-partition ordering on a small machine. Partitions can be added later but not removed, and adding them changes which partition a key maps to, so in production you size them for the parallelism you expect.

**How does the producer avoid duplicates and data loss?**
`enable.idempotence=true` with `acks=all`. The broker gives the producer an ID and tracks a sequence number per partition, so a retried batch is recognised and written only once. `acks=all` waits until the write is safely stored before acknowledging. `linger.ms=5` and lz4 compression trade a few milliseconds for much larger, cheaper batches. The producer alone sustained about 30,000 events/s with an ack p50 of about 5.5 ms.

**What happens when a consumer joins, leaves or crashes?**
The group coordinator reassigns partitions (a rebalance). The consumer uses cooperative-sticky assignment, so only the partitions that need to move are revoked and the others keep flowing. A crashed consumer is detected when its heartbeats stop, after `session.timeout.ms`. In the delivery lab, static membership (`group.instance.id`) let a restarted worker reclaim its partitions without a full rebalance.

**Why KRaft and a single broker?**
KRaft removes ZooKeeper: the brokers manage cluster metadata themselves through a Raft quorum. One broker keeps the stack small enough for a 2-core machine. The cost is no replication, so a broker failure means downtime. Replication factor 3 with `min.insync.replicas=2` is on the roadmap.

## Windows and event time

**How are rolling windows computed cheaply?**
Each user's last hour is split into 10-second buckets in a deque, with running totals. A new event updates one bucket and the totals. As time moves forward, old buckets are evicted and subtracted from the totals. Each update costs about the same no matter how many events the window holds, and features are accurate to 10 seconds, which is plenty for personalization.

**Event time or processing time, and why?**
Event time: the moment the user actually did something, stamped in the event. Processing time depends on when the pipeline happens to run. After a restart, an hour of backlog read in 30 seconds would look like 30 seconds of activity. With event time, a replay produces the same features as living through the hour live.

**What is a watermark here, and how was the bound chosen?**
A watermark is Flink's running estimate that "event time has now reached T". Here it is the newest event time seen, minus a 5-second bound for out-of-order arrival, taking the minimum across partitions. A larger bound means fewer events are classed as late, but anything that waits for the watermark reacts more slowly. Features update on every event regardless, and only idle-user decay and late-data labelling wait for the watermark, so a small bound costs little. Partitions that go quiet are excluded after 30 seconds (idleness), so one quiet partition cannot freeze the clock for everyone.

**How are late events handled?**
An event behind the watermark but still within the last hour is counted in its correct 10-second bucket, and a metric records that it was late. An event more than an hour behind the watermark can no longer affect any window, so it goes to a side output and on to the dead-letter topic with the reason, instead of being dropped silently.

**Why not use Flink's built-in window operators?**
They emit a result when a window closes. A 1-hour window sliding every 10 seconds would emit at most once per slide, and would keep a separate copy of the state for every overlapping window. A `KeyedProcessFunction` updates features on every event and keeps one compact bucket structure per user. The trade-off is that features are provisional: a late event can still change them, which suits serving features.

**How do quiet users' features change if they send nothing?**
Each user has an event-time timer at the next whole minute. When the watermark passes it, the window slides forward, so `plays_5m` drops to 0 five minutes after the user stops. After an hour of silence, the user's state and Redis key are deleted. This doubles as state cleanup, done in event time rather than with Flink's built-in state TTL, which counts processing time.

## Backpressure and throughput

**What happens when events arrive faster than they can be processed?**
Kafka absorbs the difference: unconsumed events simply wait in the log, and consumer lag grows. Nothing is lost, and latency rises instead. Inside Flink, a slow operator fills its input buffers, and upstream operators block on them. That is backpressure, and it travels back to the source, which reads from Kafka more slowly. In the PyFlink runs, latency growing over the course of each run was exactly that queue building up.

**How does the generator behave under backpressure?**
If the producer's local queue is full (`BufferError`), it serves delivery callbacks and retries rather than dropping events. It also stamps each event with its *scheduled* send time, so any slip shows up in the latency numbers instead of quietly lowering the offered load.

**Why did a shorter batch wait help Stage 1, but a longer one help PyFlink?**
In Stage 1, a batch costs almost nothing beyond its events, so waiting only adds delay: at 1,000 events/s, p99 went from 46 ms with a 5 ms wait to 182 ms with a 100 ms wait. In PyFlink, every bundle that crosses between Java and Python has a fixed round-trip cost. Tiny bundles spend most of their time on that cost, so larger bundles raised capacity and cut p99 at 500 events/s from about 1.9 s to 690 ms.

**What limits Stage 1?**
The CPU of a single Python process. Around 10,000 events/s it stopped keeping up, and most of the remaining delay was building up before the consumer. The next step would be more partitions and more consumer instances in the group, which works because each user is owned by exactly one partition.

## Delivery guarantees and state

**Which delivery guarantee does Stage 1 provide, and why is that enough?**
At-least-once. Offsets are stored only after the features are written to Redis, so a crash can repeat work but never skip it. Redis receives the *latest feature values* (an overwrite), not an increment, so a repeated write produces the same result. Repeats are harmless.

**Where does "exactly-once" really come from?**
From two things together: state and input position saved atomically, and side effects that tolerate a replay. Flink's checkpoints give the first part. Each checkpoint stores keyed state and Kafka offsets together, so after a restore, every event affects the state exactly once. The Redis write is outside the checkpoint, so it may be repeated, and it is harmless for the same overwrite reason. The delivery lab demonstrates the general pattern: record the last applied offset in the same transaction as the update, and skip anything already applied.

**How do Flink checkpoints work, in one paragraph?**
Every 10 seconds the JobManager injects a barrier marker at the sources. When an operator has received the barrier on all of its inputs (alignment), it snapshots its state and passes the barrier on. A checkpoint is complete once every operator has snapshotted. The Kafka source's offsets are part of its state, so restoring a checkpoint rewinds the input to exactly the point that matches the saved state.

**Why keep state in Flink rather than in Redis?**
Reading and writing Redis for every event would put a network round trip on the hot path. It would also make state and Kafka offsets impossible to save together, because they would live in two systems. Flink's local keyed state is fast and saved consistently with the offsets. Redis is used only as the serving copy.

**Why does Redis run without persistence?**
Everything in it can be recomputed from Kafka, which keeps 24 hours of events. Persistence would add write overhead for data we never need to restore. After a Redis restart, features refill as events arrive (3,030 keys within seconds in testing), and a rebuild by replay covers quiet users.

**Why fixed operator uids in Flink?**
A checkpoint stores each operator's state under that operator's ID. Without fixed uids, Flink derives IDs from the shape of the job graph, so adding a step changes them and old checkpoints no longer restore. Fixed uids keep state restorable across code changes.

## Serving and measurement

**What does the API return for a user it has never seen?**
Explicit defaults (zero counts, empty genre) with `found: false`, instead of an error. The caller, usually a ranking model, gets a well-formed answer and can treat cold-start users differently. Every response includes `age_ms`, so stale features are visible rather than hidden.

**Why report p50, p95 and p99 rather than averages?**
The average hides the slow requests users actually notice. With many feature lookups per page, someone hits the p99 often. Showing all three separates typical behaviour from tail behaviour. The checkpoint experiment, for example, could only have shown up in the tail.

**Why rerun Stage 1 next to Flink instead of reusing older numbers?**
The earlier sweeps ran on a 2-core machine and the Flink comparison on 4 cores. A comparison is only meaningful on the same hardware, at the same time, with nothing else running.

**Is Flink the wrong choice, then?**
Not in general. Flink earns its place with large state, many machines, exactly-once state, and correct event time under failures and replays, and none of that comes free in a hand-written consumer. In this project the cost came mostly from running the feature logic in Python. The roadmap item (feature operator in Java, or Flink SQL `HOP` windows) would measure how much of the gap was the language boundary rather than Flink itself.
