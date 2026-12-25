# Real-Time Feature Pipeline (Kafka · Flink · Redis)

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/YOUR_GITHUB_USERNAME/realtime-feature-pipeline)

Streams synthetic user-interaction events through Kafka, computes real-time
personalization features (first in plain Python, then in Apache Flink), stores
them in Redis as an online feature store, and serves them via FastAPI.
**Target: end-to-end p99 latency under 500 ms.**

## Architecture
_Diagram coming in Step 12._

## Tech stack
| Layer | Tool |
|---|---|
| Event log | Apache Kafka (KRaft mode) |
| Stream processing | Python consumer (Stage 1), PyFlink (Stage 2) |
| Online feature store | Redis |
| Serving | FastAPI |
| Environment | GitHub Codespaces + Docker Compose |

## Repo layout
| Path | Purpose |
|---|---|
| `common/` | Shared event schema and config |
| `generator/` | Synthetic clickstream producer |
| `stage1_consumer/` | Python rolling-feature consumer |
| `stage2_flink/` | PyFlink windowed-feature job |
| `api/` | FastAPI feature-serving endpoint |
| `bench/` | Latency measurement tools |
| `results/` | Benchmark outputs |

## Quickstart
```bash
make up       # start Kafka (KRaft) + Redis, wait for health checks
make smoke    # verify Kafka + Redis are reachable from Python
```

## Latency results (Stage 1, 2-core GitHub Codespace)
End-to-end latency = scheduled send time -> features visible in Redis.
5 s warm-up discarded, 30 s measured per run. Consumer batch wait: 5 ms.

![Stage 1 latency vs rate](results/latency_rate_sweep_b5.png)

- p99 stays **under 500 ms up to 5,000 events/s** (289 ms at 5,000); the system saturates around 8,500 events/s.
- At saturation the delay is queueing in Kafka (consumer lag), not processing: at 10,000 events/s,
  5.5 s of the 7.4 s p99 is spent before the consumer.
- The consumer's batch wait was the biggest single factor: at 1,000 events/s, a 5 ms wait gives
  p99 45 ms versus 115 ms with 50 ms. With the 50 ms wait, the target was only met up to 2,500 events/s.

Full tables: [5 ms sweep](results/latency_rate_sweep_b5.md) · [50 ms sweep](results/latency_rate_sweep.md) · [batch-wait experiment](results/latency_batch_wait.md)

## Roadmap
- [x] 1. Codespace + repo setup
- [x] 2. Kafka + Redis via Docker Compose
- [x] 3. Event schema + topic design
- [x] 4. Event generator
- [x] 5. Stage 1 consumer
- [x] 6. Redis feature store + FastAPI
- [x] 7. Latency measurement
- [ ] 8. Failure handling & delivery guarantees
- [ ] 9. PyFlink setup
- [ ] 10. Windows, watermarks, late data
- [ ] 11. Flink latency comparison
- [ ] 12. Final docs

## Cleanup
```bash
make down     # stop containers, keep Kafka data
make clean    # stop containers and delete Kafka data
make nuke     # also prune unused images and build cache
```
Stop your codespace when you're done: Command Palette → "Codespaces: Stop Current Codespace".


## Learning notes
Foundational notes I wrote while building this project:
- [Kafka](docs/notes/Kafka-and-Flink-README.md)
- [Redis](docs/notes/Redis-README.md)
- [Docker & containers](docs/notes/Docker-README.md)