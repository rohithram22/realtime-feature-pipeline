.PHONY: up down ps logs smoke clean nuke topics demo schema test produce consume api bench bench-batch bench-api lab-setup lab flink-setup flink-selftest flink flink-restore flink-clean bench-engines bench-ckpt

up:            ## start Kafka + Redis and wait until healthy
	docker compose up -d --wait

down:          ## stop containers (Kafka data volume is kept)
	docker compose down

ps:            ## show container status + health
	docker compose ps

logs:          ## follow logs from all services
	docker compose logs -f

smoke:         ## verify the dev container can reach Kafka and Redis
	python scripts/smoke_test.py

clean:         ## stop containers AND delete Kafka data (fresh start)
	docker compose down -v

nuke:          ## also remove unused images and build cache to free disk
	docker compose down -v
	docker image prune -f
	docker builder prune -f

topics:        ## create user-events + DLQ topics (safe to re-run)
	python -m scripts.create_topics

demo:          ## see keys, partitions and ordering in action
	python -m scripts.partition_demo

schema:        ## export the event contract as JSON Schema
	python -m scripts.export_schema

test:          ## run unit tests
	python -m pytest -q	

RATE ?= 200
DURATION ?= 30

produce:       ## stream events into Kafka, e.g. make produce RATE=1000 DURATION=60
	python -m generator.produce --rate $(RATE) --duration $(DURATION)

consume:       ## run the Stage 1 feature consumer (Ctrl-C to stop)
	python -m stage1_consumer.consume

api:           ## serve features at http://localhost:8000 (docs at /docs)
	uvicorn api.main:app --port 8000

bench:         ## Stage 1 end-to-end latency across event rates (~5 min)
	python -m bench.run_latency

bench-batch:   ## how the consumer's batch wait changes latency at 1,000 ev/s (~3 min)
	python -m bench.run_latency --rates 1000 --batch-timeouts 5 20 50 100 --name batch_wait

bench-api:     ## serving latency of the feature API (run `make api` in another terminal first)
	python -m bench.api_latency --concurrency 1 10 50

lab-setup:     ## failure lab: create lab-events with 100,000 known events
	python -m failure_lab.delivery_demo setup

lab:           ## failure lab: count them three ways while crashing on purpose
	python -m failure_lab.delivery_demo run at-most-once
	python -m failure_lab.delivery_demo run at-least-once
	python -m failure_lab.delivery_demo run exactly-once

KAFKA_CONNECTOR = flink-sql-connector-kafka-5.1.0-2.3.jar

flink-setup:   ## install PyFlink (~750 MB) and download Flink's Kafka connector
	pip install -r requirements-flink.txt
	mkdir -p jars
	curl -fL -o jars/$(KAFKA_CONNECTOR) https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/$(KAFKA_CONNECTOR)

flink-selftest: ## prove Flink computes exactly the same features as Stage 1 (no Kafka needed)
	python -m stage2_flink.selftest

flink:         ## run the Stage 2 Flink job (stop `make consume` first)
	python -m stage2_flink.job

flink-restore: ## restart the Flink job from its newest checkpoint
	python -m stage2_flink.job --restore latest

flink-clean:   ## delete saved Flink checkpoints (needed once after Step 10's graph change)
	rm -rf flink-checkpoints	

bench-engines:  ## Stage 1 vs Flink at the same rates, same machine (~15 min)
	python -m bench.run_latency --engines stage1 flink --rates 100 500 1000 2500 5000 --warmup 10 --name engines

bench-ckpt:     ## Flink at 1,000/s with checkpoints pushed out to every 10 min
	python -m bench.run_latency --engines flink --rates 1000 --warmup 10 --name flink_no_ckpt --flink-args "--checkpoint-ms 600000"
