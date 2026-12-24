.PHONY: up down ps logs smoke clean nuke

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

.PHONY: up down ps logs smoke clean nuke topics demo schema test

topics:        ## create user-events + DLQ topics (safe to re-run)
	python -m scripts.create_topics

demo:          ## see keys, partitions and ordering in action
	python -m scripts.partition_demo

schema:        ## export the event contract as JSON Schema
	python -m scripts.export_schema

test:          ## run unit tests
	python -m pytest -q	