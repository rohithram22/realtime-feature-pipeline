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