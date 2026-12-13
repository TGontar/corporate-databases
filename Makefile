.PHONY: up down reset generate increment etl audit verify

PYTHON = .venv/bin/python
BATCH ?= 1
SEED ?= 42

up:
	@docker compose up -d --wait --wait-timeout 120 postgres clickhouse
	@docker compose run --rm goose up
	@docker compose run --rm goose-clickhouse up

down:
	@docker compose down

reset:
	@docker compose down --volumes
	@$(MAKE) --no-print-directory up

generate: MOVEMENTS = 3000000
generate: DAYS = 731
generate:
	@$(PYTHON) generator/generate.py --movements $(MOVEMENTS) --days $(DAYS) --seed $(SEED)

increment: MOVEMENTS = 1000
increment: DAYS = 1
increment:
	@$(PYTHON) generator/generate.py --batch $(BATCH) --movements $(MOVEMENTS) --days $(DAYS) \
		--seed $(SEED) $(if $(filter 1,$(WITH_ERRORS)),--with-errors)

etl:
	@$(PYTHON) etl/pipeline.py

audit:
	@$(PYTHON) etl/verify.py --audit

verify: SHELL = /bin/bash
verify:
	@set -eo pipefail; \
	run=$$(date +%Y%m%d-%H%M%S)-$$$$; \
	project=warehouse-verify-$$run; \
	export WAREHOUSE_PG_PORT=15432 WAREHOUSE_CH_PORT=18123; \
	export ETL_RESULTS_DIR="results/09/$$run"; \
	mkdir -p "$$ETL_RESULTS_DIR"; \
	trap 'docker compose -p "$$project" down --volumes' EXIT; \
	make --no-print-directory up COMPOSE_PROJECT_NAME="$$project"; \
	$(PYTHON) -u etl/verify.py 2>&1 | tee "$$ETL_RESULTS_DIR/verify.log"
