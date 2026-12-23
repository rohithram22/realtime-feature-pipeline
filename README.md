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

## Latency results
_Coming in Steps 7 and 11._

## Roadmap
- [x] 1. Codespace + repo setup
- [x] 2. Kafka + Redis via Docker Compose
- [ ] 3. Event schema + topic design
- [ ] 4. Event generator
- [ ] 5. Stage 1 consumer
- [ ] 6. Redis feature store + FastAPI
- [ ] 7. Latency measurement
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