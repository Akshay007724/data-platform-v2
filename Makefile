.PHONY: up down build logs test

up:
	docker compose --env-file .env up -d

down:
	docker compose down -v

build:
	docker compose build

logs:
	docker compose logs -f

init-minio:
	docker compose exec minio mc alias set local http://localhost:9000 minioadmin minioadmin123
	docker compose exec minio mc mb local/warehouse --ignore-existing

test:
	pytest tests/ -v
