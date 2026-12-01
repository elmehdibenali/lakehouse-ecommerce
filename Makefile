.PHONY: up down pipeline test check dashboard export

up:
	docker compose up --build -d

down:
	docker compose down

pipeline:
	docker compose exec spark python -m lakehouse all

test:
	docker compose exec spark pytest

check:
	docker compose exec spark python -m lakehouse check

dashboard:
	docker compose up --build -d dashboard

export:
	docker compose exec spark python -m lakehouse export
