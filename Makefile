PYTHON ?= python3
COMPOSE_FILES ?= -f docker-compose.yml

.PHONY: models up up-tei verify test unit-test chaos stop down clean status init-env

init-env:
	$(PYTHON) scripts/init_env.py

models:
	$(PYTHON) scripts/download_models.py

up:
	$(PYTHON) scripts/up.py $(COMPOSE_FILES)

up-tei:
	$(PYTHON) scripts/up.py -f docker-compose.yml -f docker-compose.tei.yml

verify:
	$(PYTHON) scripts/verify.py

test:
	$(PYTHON) -m pytest tests/test_acceptance.py -v -s

unit-test:
	$(PYTHON) -m pytest tests/unit -v

chaos:
	$(PYTHON) scripts/chaos_load.py

stop:
	docker compose -p vin-day28 $(COMPOSE_FILES) stop

down:
	docker compose -p vin-day28 $(COMPOSE_FILES) down

clean:
	docker compose -p vin-day28 $(COMPOSE_FILES) down -v --remove-orphans

status:
	$(PYTHON) scripts/status.py
