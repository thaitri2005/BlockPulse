.DEFAULT_GOAL := help
.PHONY: help setup test lint lock-check lake-schema up-m1 up-m2 up-airflow down k8s-up k8s-load k8s-install k8s-down

PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
UV ?= uv
COMPOSE ?= docker compose

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

setup: ## Create .venv and install pinned dependencies
	$(UV) venv .venv
	$(UV) pip install --python .venv/bin/python -r requirements.lock
	$(UV) pip install --python .venv/bin/python --no-deps -e .

test: ## Run the pytest suite (set BLOCKPULSE_TEST_DSN for Postgres tests)
	$(PYTHON) -m pytest -q

lint: ## Run Ruff lint checks
	$(PYTHON) -m ruff check src tests infra

lock-check: ## Verify requirements.lock matches pyproject.toml
	$(UV) pip compile pyproject.toml --extra all --universal --python-version 3.11 \
		--generate-hashes --no-header --annotation-style line -q -o /tmp/expected.lock
	diff -u requirements.lock /tmp/expected.lock
	rm -f /tmp/expected.lock

lake-schema: ## Regenerate Terraform Glue table schema JSON from blockpulse.lake
	$(PYTHON) -m blockpulse lake-schema --output infra/aws/terraform/lake_schema.json

up-m1: ## Start Kafka profile with Docker Compose
	$(COMPOSE) --profile m1 up -d

up-m2: ## Start Postgres, Prometheus, and Grafana with Docker Compose
	$(COMPOSE) --profile m2 up -d

up-airflow: ## Start Airflow profile with Docker Compose
	$(COMPOSE) --profile airflow up -d

down: ## Stop all Compose services
	$(COMPOSE) --profile m1 --profile m2 --profile airflow down

k8s-up: ## Create or start the local k3d cluster
	bash infra/k8s/cluster-up.sh

k8s-load: ## Build the container image and import it into k3d
	bash infra/k8s/image-load.sh

k8s-install: ## Install or upgrade the BlockPulse Helm chart into k3d
	helm upgrade --install bp infra/k8s/chart/blockpulse -n blockpulse --create-namespace --wait --wait-for-jobs

k8s-down: ## Uninstall the Helm release and stop the k3d cluster
	-helm uninstall bp -n blockpulse
	-k3d cluster stop blockpulse
