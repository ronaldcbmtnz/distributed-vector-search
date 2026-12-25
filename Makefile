# Makefile del proyecto. Rutas relativas a propósito: la carpeta del repo puede contener espacios.

VENV   ?= .venv
PY     := $(VENV)/bin/python
PIP    := $(VENV)/bin/pip
DATA_DIR ?= data
DATA_SEED ?= 20261125
DATA_N ?= 5000
DATA_DIM ?= 128
DATA_CLUSTERS ?= 32
DATA_QUERIES ?= 200
DATA_K ?= 10
COMPOSE ?= docker compose -f deploy/ray/docker-compose.yml
COMPOSE_NATIVE ?= docker compose -f deploy/native/docker-compose.yml

.DEFAULT_GOAL := help
.PHONY: help venv install test lint format typecheck check clean \
        test-integration test-raft-long test-native perf-native run-ray-local \
        data stub test-contract up-ray down-ray exp proto run-native-fake run-native-local up-native down-native \
        exp-native campaign-f3

help: ## Lista los targets
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*## "}{printf "  %-18s %s\n",$$1,$$2}'

# ───────────────────────── común ─────────────────────────
venv: ## Crea el entorno virtual (.venv) con Python 3.12
	python3.12 -m venv $(VENV)
	$(PIP) install --upgrade pip

install: venv ## Instala el paquete en modo editable con extras dev y ray
	$(PIP) install -e ".[dev,ray]" -c constraints/dev.txt

test: ## Tests unitarios (rápidos, sin Ray ni red externa: los de gRPC solo usan 127.0.0.1)
	$(PY) -m pytest

lint: ## Lint con ruff
	$(PY) -m ruff check .

format: ## Formatea con ruff
	$(PY) -m ruff format .
	$(PY) -m ruff check --fix .

typecheck: ## mypy estricto sobre core/, coordinator/ y native/ (sin el código generado)
	$(PY) -m mypy

check: lint typecheck test ## Todo lo anterior (antes de cada PR)

clean: ## Borra cachés
	rm -rf .pytest_cache .ruff_cache .mypy_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +

# ───────────────────────── sistema ─────────────────────────
test-integration: ## Tests de integración con Ray local
	$(PY) -m pytest tests/integration -m integration

test-raft-long: ## Fuzz del núcleo Raft con 500 semillas (checker de invariantes en cada tick)
	DVS_RAFT_SEEDS=500 $(PY) -m pytest tests/unit/native/raft/test_fuzz.py -q

test-native: ## 5 procesos nodo nativos reales en localhost: elección, kill -9, partición (R-15)
	$(PY) -m pytest tests/integration/native -m native

perf-native: ## Rendimiento de 5 nodos nativos: 100 000 vectores, 5 min de carga mixta (R-16)
	$(PY) -m tests.integration.native.perf $(PERF_ARGS)

run-ray-local: ## Gateway + Ray local (en proceso) en :8080; logs en runs/local
	DVS_CONFIG=deploy/ray/config.local.yaml DVS_RAY_ADDRESS=local DVS_RUN_DIR=runs/local \
		$(PY) -m uvicorn dvs.api.main_ray:app --host 127.0.0.1 --port 8080

# ───────────────────────── plataforma y verificación ─────────────────────────
data: ## Genera el dataset sintético con semilla
	"$(PY)" -m experiments.data_gen --name demo --metric L2 --seed $(DATA_SEED) --n $(DATA_N) --dim $(DATA_DIM) --n-clusters $(DATA_CLUSTERS) --n-queries $(DATA_QUERIES) --k-gt $(DATA_K) --output-dir "$(DATA_DIR)"
	"$(PY)" -m experiments.data_gen --name demo_cos --metric cosine --seed $(DATA_SEED) --n $(DATA_N) --dim $(DATA_DIM) --n-clusters $(DATA_CLUSTERS) --n-queries $(DATA_QUERIES) --k-gt $(DATA_K) --output-dir "$(DATA_DIR)"

stub: ## Levanta el servidor simulado del contrato en :8080
	$(PY) -m tools.stub_server

test-contract: ## Tests de contrato contra DVS_BASE_URL
	$(PY) -m pytest tests/contract

up-ray: ## Levanta el clúster Ray con Docker Compose
	$(COMPOSE) up --build --detach --wait --wait-timeout 300
	$(COMPOSE) exec -T ray-head ray status --address=127.0.0.1:6379
	$(COMPOSE) exec -T ray-head python /workspace/deploy/ray/check_cluster.py --expected-nodes 4

down-ray: ## Para el clúster Ray
	$(COMPOSE) down --remove-orphans

exp: ## Ejecuta un escenario: make exp SCENARIO=e2
	"$(PY)" -m experiments.runner --scenario $(or $(SCENARIO),e2) $(EXP_ARGS)

exp-native: ## Escenario de la Fase 3 en un clúster nuevo: make exp-native SCENARIO=F0-prueba (sin SCENARIO, los lista)
	"$(PY)" -m experiments.exp_native $(if $(SCENARIO),run $(SCENARIO) $(EXP_ARGS),list)

campaign-f3: ## Campaña de la Fase 3: calentamiento y todos los escenarios del catálogo
	experiments/campaign_f3.sh $(EXP_ARGS)

proto: ## Regenera src/dvs/native/proto desde proto/dvs/v1/internal.proto (J-02)
	"$(PY)" -m tools.gen_proto

run-native-fake: ## Clúster falso de 5 nodos en local, sin Raft (J-08)
	DVS_CONFIG=deploy/native/config.local.yaml "$(PY)" -m tools.fake_cluster

run-native-local: ## Gateway nativo de n1 en :8081 (J-11); storage aparte: run-native-fake
	DVS_CONFIG=deploy/native/config.local.yaml DVS_NODE_ID=n1 DVS_RUN_DIR=runs/native-local \
		"$(PY)" -m uvicorn dvs.api.main_native:app --host 127.0.0.1 --port 8081

up-native: ## 5 nodos nativos en Docker (proyecto dvs-f2), gateways en :8081..:8085 (J-13)
	$(COMPOSE_NATIVE) up --build --detach --wait --wait-timeout 300
	$(COMPOSE_NATIVE) exec -T n1 python /workspace/deploy/native/check_cluster.py

down-native: ## Para los 5 nodos nativos (los volúmenes /data se conservan; -v los borra)
	$(COMPOSE_NATIVE) down --remove-orphans $(DOWN_ARGS)
