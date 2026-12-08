# fhir-research-lakehouse. Every milestone is one target; `make all` runs M1 to M6 plus the report.
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

UV        ?= uv
RUN       := $(UV) run --frozen
FRL       := $(RUN) frl
HAPI_PORT ?= 8080
HAPI_URL  ?= http://localhost:$(HAPI_PORT)/fhir
ifndef FRL_RUN_ID
FRL_RUN_ID := $(shell date -u +%Y%m%dT%H%M%SZ)-make
endif
export FRL_RUN_ID

-include .env
export

.PHONY: help setup generate up wait load bulk-export transform deid rdf rdf-cli ml report all test test-unit \
        test-server lint typecheck clean down

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-14s %s\n",$$1,$$2}'

setup: ## Install Python deps, fetch the pinned Synthea jar + CA overlay, build the RDF CLI, pull images
	$(UV) sync --frozen
	$(FRL) setup
	$(MAKE) rdf-cli
	$(RUN) python -m frl.spark --warm
	docker compose pull

generate: ## M1: Synthea -> data/raw (bundles + bulk NDJSON), data/manifest.json
	$(FRL) generate

up: ## Start HAPI FHIR + Postgres and wait for /fhir/metadata
	docker compose up -d
	$(MAKE) wait

wait:
	@for i in $$(seq 1 90); do \
	  if curl -sf --max-time 10 -o /dev/null "$(HAPI_URL)/metadata"; then echo "HAPI ready"; exit 0; fi; sleep 4; \
	done; echo "HAPI did not become ready" >&2; exit 1

load: up ## M2: load bundles into HAPI (ordered, resumable), reconcile counts, run interop tests
	$(FRL) load
	$(RUN) pytest -m server -q

bulk-export: ## Optional: FHIR Bulk Data export from HAPI to data/raw/hapi_export
	$(FRL) bulk-export

transform: ## M3: Pathling -> bronze/silver/gold Delta, DQ report, data dictionary, lineage
	$(FRL) transform

deid: ## M4: de-identified research zone, k-anonymity report, extract audit log
	$(FRL) deid

rdf-cli:
	mvn -q -B -f src/frl/rdf_export/pom.xml -o package -DskipTests 2>/dev/null || mvn -q -B -f src/frl/rdf_export/pom.xml package -DskipTests

rdf: ## M5: research subset -> FHIR JSON -> Turtle (HAPI RDF parser) -> SPARQL
	@test -f src/frl/rdf_export/target/fhir-rdf-export.jar || $(MAKE) rdf-cli
	$(FRL) rdf

ml: ## M6: 30-day readmission model vs baseline + LACE, MLflow, reports/ml_eval.json
	$(FRL) ml

report: ## Static HTML report at reports/index.html
	$(FRL) report

all: generate load transform deid rdf ml report ## M1 to M6 + report
	@echo "make all complete (run $(FRL_RUN_ID))"

test: ## All tests whose prerequisites exist (server/spark tests skip when data or HAPI is absent)
	$(RUN) pytest -q

test-unit: ## Unit tests only (no HAPI, no generated data)
	$(RUN) pytest -q -m "not server and not spark"

test-server:
	$(RUN) pytest -q -m server

lint: ## ruff + mypy --strict
	$(RUN) ruff check src tests
	$(RUN) ruff format --check src tests
	$(RUN) mypy --strict src

typecheck:
	$(RUN) mypy --strict src

clean: ## Remove generated data, Delta tables, reports (keeps data/manifest.json)
	find data -mindepth 1 -maxdepth 1 ! -name manifest.json ! -name sample -exec rm -rf {} +
	find reports -mindepth 1 ! -name .gitkeep -exec rm -rf {} +

down: ## Stop HAPI + Postgres and delete the database volume
	docker compose down -v
	rm -f data/state/load_state.jsonl
