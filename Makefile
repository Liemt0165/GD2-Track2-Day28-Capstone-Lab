SHELL := /bin/sh
PYTHON := $(shell command -v python3 2>/dev/null || echo python)
ALL_PROFILES := --profile core --profile data --profile agents --profile observability

.PHONY: help init-env models up up-core up-data up-agents up-obs stop status verify test clean

help:
	@echo "Targets: models, up, up-core, up-data, up-agents, up-obs, verify, test, stop, status, clean"

init-env:
	@$(PYTHON) scripts/init_env.py

models:
	@$(PYTHON) scripts/download_models.py

up-obs: init-env
	docker compose --profile observability up -d --build
	@$(PYTHON) scripts/wait_healthy.py --profile observability --timeout 180

up-core: init-env models
	docker compose --profile core up -d --build
	@$(PYTHON) scripts/wait_healthy.py --profile core --timeout 180

up-data: init-env models
	docker compose --profile core --profile data up -d --build
	@$(PYTHON) scripts/wait_healthy.py --profile core --profile data --timeout 240

up-agents: init-env models
	docker compose --profile core --profile agents up -d --build
	@$(PYTHON) scripts/wait_healthy.py --profile core --profile agents --timeout 300

up: init-env models
	docker compose $(ALL_PROFILES) up -d --build
	@$(PYTHON) scripts/wait_healthy.py --profile core --profile data --profile agents --profile observability --timeout 360

verify:
	@$(PYTHON) tests/verify.py

test:
	@$(PYTHON) tests/acceptance_test.py

stop:
	docker compose $(ALL_PROFILES) stop

status:
	docker compose $(ALL_PROFILES) ps

clean:
	docker compose $(ALL_PROFILES) down -v
