.PHONY: up down logs test lint format

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f --tail=200

test:
	pytest -q

lint:
	ruff check .

format:
	ruff format .
