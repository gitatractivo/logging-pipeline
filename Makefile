APP_NAME=logging-pipeline

.PHONY: help build up down logs clean test lint fmt

help:
	@echo "make build      - Build all services locally (if needed)"
	@echo "make up         - Start full stack (docker-compose)"
	@echo "make down       - Stop stack"
	@echo "make logs       - Tail logs"
	@echo "make test       - Run tests"
	@echo "make clean      - Cleanup containers/volumes"

build:
	docker compose -f deployments/docker-compose.yml build

up:
	docker compose -f deployments/docker-compose.yml up -d

down:
	docker compose -f deployments/docker-compose.yml down

logs:
	docker compose -f deployments/docker-compose.yml logs -f

test:
	go test ./...

clean:
	docker compose -f deployments/docker-compose.yml down -v
	docker system prune -f
