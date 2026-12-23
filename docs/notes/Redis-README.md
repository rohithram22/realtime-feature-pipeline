# Redis — A practical conceptual guide

## 1. The mental model

Redis is a network-accessible data store that keeps its working dataset
primarily in RAM. Applications send commands to a Redis server to read
and update values by key. RAM access and efficient data structures make
it useful for low-latency workloads, although network latency and
workload still matter.

Unlike a Python dictionary, Redis runs independently of your application
and can be shared by multiple clients. It can serve as a cache, session
store, counter service, leaderboard or online feature store. It is not
necessarily temporary: persistence is configurable.

## 2. Data structures

| Type       | Mental model                           | Example                                |
|------------|----------------------------------------|----------------------------------------|
| String     | One value, including bytes or a number | Latest power reading or counter        |
| Hash       | Dictionary of fields under one key     | Vehicle voltage, current and timestamp |
| List       | Ordered sequence                       | Simple work queue                      |
| Set        | Unique members                         | Unique active vehicle IDs              |
| Sorted set | Members ordered by score               | Vehicles ranked by power consumption   |
| Stream     | Append-oriented event collection       | Lightweight event processing           |

A Redis hash is like a small dictionary nested under a Redis key. For
example:

``` text
vehicle:42 -> { voltage: 400, current: 20, power: 8000 }
```

Commands such as INCR perform atomic increments, preventing concurrent
clients from losing updates through a read-modify-write race. A sequence
of separate commands is not automatically atomic; transactions or
server-side scripts can coordinate operations.

## 3. Caching: reads and writes

Redis does not automatically know about your main database. Your
application or integration implements the caching strategy.

### Cache-aside reads

``` text
Application -> Redis lookup
                 |       |
                Hit     Miss
                 |       |
              Return   Main database
                         |
                    Populate Redis
                         |
                       Return
```

A cache hit avoids a database read. A miss incurs both lookups, but
populating Redis makes subsequent requests faster. Checking the database
first on every read generally defeats the purpose of this pattern. The
benefit depends on the hit rate and cost of the underlying database
queries.

### Cache-aside writes

A common approach is to update the authoritative database first, then
invalidate or refresh the corresponding Redis entry. The next cache miss
can fetch the new value. These are separate operations, so concurrent
updates and failures can still cause stale entries; use expiration and a
consistency strategy appropriate to the application.

### Other write patterns

- **Write-through:** the application or caching layer synchronously
  updates the authoritative store and cache.
- **Write-behind:** updates are accepted in a fast store and propagated
  asynchronously to the database. This requires careful durability and
  retry design.
- **Direct Redis writes:** the application writes to Redis itself. No
  main database is updated unless the surrounding system explicitly does
  so.

Redis persistence is not the same as synchronizing a separate database.

## 4. Expiration and eviction

A time to live (TTL) determines when a key expires. For example, a
cached vehicle profile might expire after five minutes. Redis removes
expired keys through access-time checks and background expiration work.

Eviction is different: when configured memory limits are reached, Redis
may remove keys according to a policy such as approximate
least-recently-used (LRU) or least-frequently-used (LFU). With
noeviction, memory-growing writes may instead fail. Choose a policy
based on whether keys are disposable cache entries or important
application state.

TTL helps bound staleness but does not guarantee immediate consistency
with the source database.

## 5. Persistence and recovery

Redis works from RAM, but can save data to disk using either or both
mechanisms:

| Mechanism              | How it works                                  | Failure tradeoff                                      |
|------------------------|-----------------------------------------------|-------------------------------------------------------|
| RDB snapshots          | Periodically save a point-in-time dataset     | Writes since the last successful snapshot may be lost |
| AOF (append-only file) | Record write operations for replay on restart | Loss window depends on disk synchronization policy    |

AOF commonly uses an every-second fsync policy, which can lose roughly a
second of recent writes in typical crash scenarios. More frequent
synchronization can reduce that risk at a performance cost. AOF
rewriting controls file growth. When both persistence modes are enabled,
Redis normally uses AOF for recovery.

Without persistence, restarting the process can lose the dataset.
Persistence files should live on a durable volume in Docker. A local
persistence file is not a complete backup strategy: independent backups
and recovery testing protect against disk loss and accidental deletion.

For disposable caches, rebuilding from the source of truth may be
preferable to strong persistence. For irreplaceable data, explicitly
design durability and recovery.

## 6. Replication and scaling

A Redis primary can replicate writes to replicas, usually
asynchronously. Replicas can serve reads where stale results are
acceptable. Replication helps availability but is not a substitute for
persistence or backups; recent writes can be lost during failover.

Redis Sentinel provides monitoring and automatic failover for
non-clustered primary-replica deployments. Redis Cluster distributes
keys across shards using hash slots and can use replicas for
availability. Replication copies data; sharding distributes different
subsets of data. These are introductory architecture concepts rather
than topics explored deeply in our discussion.

## 7. Redis with Kafka and Flink

``` text
Vehicle sensors / ECU
        |
Producer application
        |
Kafka: retained event history
        |
Python consumer or Flink: calculate power
        |
Redis: latest power per vehicle
        |
Dashboard / API: fast lookup
```

For example, voltage 400 V multiplied by current 20 A gives 8,000 W. The
consumer can store the result in a Redis hash keyed by vehicle ID. Kafka
retains the stream; Flink or Python performs computation; Redis serves
the latest state quickly.

This is an illustrative architecture, not a claim about Tesla’s internal
implementation. Redis in this example is a materialized view, not
necessarily a cache-aside copy of a database. Rebuilding it from Kafka
requires sufficient retained history or another source of truth.

Kafka consumers may replay an event after crashing before an offset
commit. Setting the same value again can be idempotent, provided it does
not overwrite newer state. Incrementing a counter twice is not. For
deduplication, use an event ID and atomically check and record it
together with the update. Keep deduplication state for the relevant
replay window.

## 8. Docker and practical debugging

On a shared Docker Compose network, the Python consumer can connect to
`redis:6379` if the service is named redis. Inside the consumer
container, localhost refers to that consumer, not Redis. Use a named
volume at Redis’s configured data directory if persistence is required.
Avoid exposing Redis publicly without appropriate authentication,
network restrictions and security configuration.

- Slow reads: check network latency, expensive commands, large values
  and cache hit rate.
- Missing keys: check TTL, eviction, database selection and
  restart/persistence behavior.
- Stale values: inspect cache invalidation and concurrent updates.
- Memory growth: inspect key sizes, TTL coverage and memory policy.
- Duplicate effects: inspect Kafka retries, offset commits and atomic
  deduplication.

## 9. The big picture

Kafka is a durable event log; Flink is a distributed computation engine;
Redis is a fast data-serving layer. A Python consumer is sufficient for
simple calculations. Redis is valuable when applications need quick
access to current state without repeatedly querying slower storage. Its
speed, memory limits, consistency and durability are separate design
decisions.
