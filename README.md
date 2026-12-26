# Real-time feature pipeline for personalization

Synthetic listening events (plays, skips, finishes, ratings) flow through **Apache Kafka**. Rolling per-user features ("plays in the last 5 minutes", "skip rate in the last hour", "top genre in the last hour", and more) are computed **twice**, once by a plain Python consumer and once by **Apache Flink (PyFlink)**. They are written to **Redis** as an online feature store and served by **FastAPI**. Every stage is measured end to end against a **sub-500 ms p99** target.

![Architecture](docs/architecture.svg)

## Results at a glance

| | Stage 1: Python consumer | Stage 2: PyFlink |
|---|---|---|
| End-to-end p99, 500 events/s | **16 ms** | 1,963 ms default, **690 ms** tuned |
| End-to-end p99, 5,000 events/s | **43 ms** | did not keep up (queue grew without bound) |
| Survives a crash | rebuilds state by replaying the last hour from Kafka | restores state and offsets from a checkpoint |
| Event time, late data, idle-user decay | per-user clock only | watermarks, event-time timers, side output for too-late events |

All latency numbers were measured on a 4-core GitHub Codespace, from the generator's **scheduled** send time to the moment the features could be read from Redis. Using the scheduled time avoids coordinated omission: if the generator falls behind, that delay counts.

**What this shows:** a single Python process comfortably meets the latency target at 5,000 events/s. Flink brings durable state, correct event-time semantics and horizontal scaling. In its Python form, though, it pays for every event crossing between the Java runtime and Python worker processes, and on this machine that crossing was the bottleneck. See [Why Stage 2 is slower](#why-stage-2-is-slower-and-what-would-fix-it).

## What it computes

For every user, over 10-second buckets that slide with event time:

| Feature | Meaning |
|---|---|
| `plays_5m`, `plays_1h` | plays in the last 5 minutes / hour |
| `skips_1h`, `finishes_1h`, `skip_rate_1h` | skip behaviour over the last hour |
| `avg_rating_1h` | mean explicit rating in the last hour (empty if none) |
| `top_genre_1h`, `top_genre_share_1h` | most-played genre and its share |
| `as_of_event_time_ms`, `computed_at_ms` | how fresh the features are, in event time and wall time |

The feature logic lives in one class (`stage1_consumer/features.py: UserWindow`). Stage 1 and Stage 2 both use it, and a self-test checks that Flink produces **exactly** the same features as Stage 1 for the same 5,000 events (0 mismatches).

## Architecture

**Event generator** (`generator/`). Users and items follow Zipf distributions, so a few users are very active, as in real traffic. Each user has a genre taste profile and a session state machine. A configurable fraction of events arrive late (5 s to 2 min, or more for tests) or malformed. The producer is idempotent (`acks=all`, lz4, `linger.ms=5`) and paces itself on a schedule.

**Kafka** (`docker-compose.yml`). A single KRaft broker (no ZooKeeper). Topic `user-events` has 3 partitions, keyed by `user_id` with the murmur2 partitioner (the Java client's default), so every event for one user lands on the same partition, in order. Invalid and too-late events go to `user-events-dlq` with the reason attached.

**Stage 1, Python consumer** (`stage1_consumer/`). Reads in small batches, updates each user's window and writes the newest features per user to Redis in one pipelined round trip. Offsets are committed only **after** the Redis write (at-least-once). Because features are overwritten rather than incremented, a replayed event cannot double-count. On restart, `--rebuild-minutes 60` replays the last hour from Kafka (`offsets_for_times`) to rebuild in-memory state before resuming.

**Stage 2, PyFlink** (`stage2_flink/`). Kafka source → parse (bad events to a side output) → `key_by(user_id)` → a `KeyedProcessFunction` holding each user's window in Flink-managed keyed state.
- Exactly-once state checkpoints every 10 s, with Kafka offsets stored inside the checkpoint.
- Watermarks with a bounded out-of-orderness of 5 s and 30 s idleness.
- Event-time timers slide quiet users' windows forward once a minute, and delete their state and Redis key after an hour of silence.
- Events more than an hour behind the watermark go to the dead-letter topic.
- Every operator has a fixed `uid`, so checkpoints survive code changes.

**Redis** (online store). One hash per user, `features:v1:user:<id>`, with a 2 h TTL. Persistence is off on purpose: Kafka is the source of truth, and the store can be rebuilt from it.

**FastAPI** (`api/`). `GET /features/{user_id}` and a batch endpoint for up to 100 users. Unknown users get explicit defaults with `found: false`, and every response carries `age_ms` so callers can see how stale the features are.

## Latency results

### Stage 1 vs Stage 2, same machine, same session

Batch wait = 5 ms. Stage 2 at its default parallelism of 3.

| Engine | Rate (ev/s) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Before feature code p50 / p99 | Feature code to Redis p50 / p99 |
|:---|---:|---:|---:|---:|---:|---:|---:|
| Stage 1 | 100 | 9 | 12 | 15 | 53 | 9 / 13 | 1 / 2 |
| Stage 1 | 500 | 9 | 14 | 16 | 45 | 9 / 15 | 1 / 3 |
| Stage 1 | 1,000 | 9 | 14 | 27 | 51 | 8 / 20 | 1 / 7 |
| Stage 1 | 2,500 | 11 | 18 | 25 | 45 | 9 / 19 | 2 / 8 |
| Stage 1 | 5,000 | 13 | 28 | 43 | 104 | 9 / 26 | 4 / 20 |
| PyFlink | 100 | 62 | 1,212 | 2,112 | 2,772 | 40 / 2,061 | 16 / 88 |
| PyFlink | 500 | 4,583 | 10,235 | 11,368 | 12,411 | 4,568 / 11,355 | 8 / 891 |
| PyFlink | 1,000 | 13,602 | 19,154 | 21,124 | 22,006 | 13,585 / 21,107 | 6 / 707 |
| PyFlink | 2,500 | 32,223 | 44,751 | 45,587 | 46,234 | 32,200 / 45,565 | 6 / 829 |
| PyFlink | 5,000 | 61,293 | 85,979 | 87,037 | 87,494 | 61,267 / 87,015 | 6 / 851 |

![Stage 1 vs PyFlink latency](results/latency_engines.png)

Stage 1 stays under 50 ms p99 up to 5,000 events/s. For PyFlink, latency grows with the rate and with the length of the run, which is the signature of a queue that is not being drained: the job processes events more slowly than they arrive. Nearly all of the delay is **before** the feature code receives the event. Once our code has an event, it writes it to Redis in a few milliseconds.

### Finding the Stage 2 bottleneck

Every run below is at 500 events/s, with one change at a time:

| Experiment | p50 (ms) | p99 (ms) | max (ms) | What it showed |
|:---|---:|---:|---:|:---|
| Default (parallelism 3) | 4,583 | 11,368 | 12,411 | baseline: falls behind |
| Parallelism 2 | 646 | 3,532 | 3,976 | fewer copies are faster: CPU contention |
| Parallelism 1 | 239 | 1,963 | 2,193 | best parallelism on 4 cores |
| Parallelism 1, idle-user timers off | 470 | 1,862 | 2,064 | timers are **not** the cause |
| Parallelism 3 at 1,000 ev/s, checkpoints every 10 min instead of 10 s | 18,483 | 26,572 | 27,172 | checkpoints are **not** the cause |
| Parallelism 1, Python bundle 50 ms | 329 | 1,399 | 1,546 | bigger Java↔Python batches help |
| Parallelism 1, bundle 50 ms + Redis flush 50 ms | 403 | **690** | 798 | best result: tail cut about 3× |

Flink's web UI during the parallelism-1 run settled it: the **feature operator was 97% busy**, and the source (with the parse step chained into it) was 70% busy and 17% backpressured, waiting on it. At 500 events/s, the feature step was running at capacity.

### Why Stage 2 is slower, and what would fix it

PyFlink runs Python functions in **separate worker processes**. Each event goes from the Java source to a Python worker for parsing, back to Java for the shuffle by user, then to a second Python worker for the feature logic. Records cross each boundary in *bundles*, and every bundle has a fixed round-trip cost. At a few hundred events per second with a 5 ms bundle limit, each bundle carries only two or three events, so most of the time goes into round trips rather than into our code. Each Redis flush timer adds another round trip.

That is why **waiting longer made it faster**, the opposite of Stage 1, where a shorter batch wait gave lower latency. Larger bundles spread the fixed cost over more events. More parallel copies made things worse, because each copy adds Python worker processes competing for 4 cores.

**What would fix it:** take Python off the per-event path. The feature operator could be written in Java or Scala as a `KeyedProcessFunction`, or the windowed aggregations expressed in **Flink SQL** (`HOP` windows grouped by user). Either way the work stays inside the JVM, with no cross-process hop per event. I left that out of scope deliberately. The goal of Stage 2 was to learn Flink's model of keyed state, checkpoints, event time and recovery while reusing the exact feature logic from Stage 1, and the diagnosis above shows where the cost comes from. It is the first item on the roadmap.

## Failure handling

Each failure was tested deliberately (`failure_lab/` and the step-by-step tests):

| Failure | What happens | Verified |
|:---|:---|:---|
| Consumer killed | restarts, replays the last hour from Kafka, rebuilds windows, resumes | about 156k events replayed; a heavy user's counts matched the values from before the kill |
| Redis restarted (data lost) | the writer retries with exponential backoff, and features refill as events arrive | 3,030 keys back within seconds |
| Kafka restarted | the consumer reports lag as unknown and keeps going instead of crashing | survived a broker restart |
| Malformed events | sent to `user-events-dlq` with the validation error | DLQ messages inspected |
| Too-late events (Stage 2) | side output → DLQ, counted in a Flink metric | `too_late_events` rose, DLQ shows the reason |
| Flink job killed | restored from the newest checkpoint: state and Kafka offsets together | counts continued from where they stopped |

**Delivery guarantees, measured.** 100,000 events, with the worker crashed 13 times in each mode:

| Mode | How offsets and writes are ordered | Result |
|:---|:---|---:|
| At-most-once | commit offsets, then write | 97,400 (2,600 lost) |
| At-least-once | write, then commit offsets | 102,600 (2,600 duplicated) |
| Exactly-once (effectively) | add the count and record the last offset in one Redis transaction; skip batches already recorded | **100,000** |

## Run it

Requires Docker and Python 3.11 (the dev container sets everything up in GitHub Codespaces; Stage 2 also needs Java 17).

```bash
make up              # Kafka + Redis, waits until healthy
make topics          # create user-events and user-events-dlq
make test            # 57 unit tests
make produce         # generator: RATE=200 DURATION=30 by default
make consume         # Stage 1 consumer
make api             # FastAPI on :8000   ->  curl localhost:8000/features/206

make flink-setup     # once: PyFlink + Kafka connector jar
make flink-selftest  # Flink vs Stage 1 on 5,000 events: expect 0 mismatches
make flink           # Stage 2 (stop Stage 1 first: one writer per key). Web UI on :8081
make flink-restore   # restart Stage 2 from its newest checkpoint

make bench           # Stage 1 latency sweep
make bench-engines   # Stage 1 vs Flink at the same rates
make lab             # delivery-guarantee experiment
```

**Cleanup:** `make down` stops the containers and keeps their data. `make clean` removes containers and volumes. `make nuke` also removes the images. `make flink-clean` deletes saved Flink checkpoints. In Codespaces, stop the codespace when you are done, because idle time still counts against your core hours.

## Repository layout

```
common/          event schema (Pydantic), config, Redis key layout
generator/       simulation + paced idempotent producer
stage1_consumer/ UserWindow feature logic, Redis sink, consumer with replay rebuild
stage2_flink/    PyFlink job, event-time rules, self-test against Stage 1
api/             FastAPI serving layer
bench/           end-to-end and API latency benchmarks, analysis and charts
failure_lab/     delivery-guarantee experiment
results/         benchmark tables (.md), raw numbers (.json) and charts (.png)
docs/            architecture diagram, event schema, design Q&A, learning notes
tests/           unit tests (no Kafka needed)
```

## Design decisions

The reasoning behind the main choices is written up in **[docs/DESIGN_QA.md](docs/DESIGN_QA.md)**: partitioning, delivery guarantees, windows and event time, backpressure, state and recovery, and how latency was measured.

## Learning notes

My own notes from building this are in [`docs/notes/`](docs/notes/).

## Roadmap

1. **Move Stage 2's hot path into the JVM.** Write the feature operator in Java, or the windows in Flink SQL, and rerun the same benchmark to measure how much of the gap was the Python boundary.
2. **Schema Registry with Avro or Protobuf**, instead of JSON validated only in code, for enforced schema evolution between producer and consumers.
3. **Exactly-once into Redis from Flink.** Write features with the checkpoint ID or offset, so writes replayed after a restore are recognised and skipped.
4. **More than one broker** (replication factor 3, `min.insync.replicas=2`), to show leader failover without losing data.
5. **Offline/online consistency.** Write the same features to a file store for training, so the training data and the serving data match exactly.
