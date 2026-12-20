SHELL := /bin/bash
COMPOSE := docker compose -f deploy/docker-compose.yml
GOBIN := $(shell go env GOPATH)/bin

.PHONY: help tools proto build up down reset ps logs test test-go test-py lint dashboards fault clear demo

help: ## Show targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

tools: ## Install codegen tools
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest

proto: ## Lint the proto, regenerate Go code, sync the embedded schema copy
	buf lint
	PATH="$$PATH:$(GOBIN)" buf generate
	cp proto/pulsegrid/v1/telemetry.proto go/internal/schema/telemetry.proto

build: ## Build Go binaries (bin/) and Docker images
	cd go && go build -o ../bin/ ./cmd/...
	$(COMPOSE) build

up: ## Start the whole stack
	mkdir -p out/issues
	$(COMPOSE) up -d --build
	@echo "API docs  http://localhost:8080/docs"
	@echo "Grafana   http://localhost:3000"
	@echo "Console   http://localhost:8088"

down: ## Stop the stack (keeps data)
	$(COMPOSE) down

reset: ## Stop the stack and delete all data volumes
	$(COMPOSE) down -v
	rm -rf out/issues/*.md

ps: ## Service status
	$(COMPOSE) ps

logs: ## Follow logs (S=service to filter)
	$(COMPOSE) logs -f --tail 50 $(S)

test: test-go test-py ## Run all tests (integration tests use the running stack, else skip)

test-go:
	cd go && go vet ./... && go test ./...

test-py:
	cd py && uv run pytest -q

lint: ## Lint Go, Python and protobuf
	buf lint
	cd go && go vet ./...
	cd py && uv run ruff check src tests && uv run ruff format --check src tests

dashboards: ## Regenerate Grafana dashboards
	python3 scripts/gen_dashboards.py

fault: ## Inject the demo fault: +25% battery & wakeups on OS 18.2 / Phone16-Pro
	cd go && go build -o ../bin/pulsectl ./cmd/pulsectl
	./bin/pulsectl fault add --os 18.2 --model Phone16-Pro --metric battery_drain_pct_hr,cpu_wakeups_min --mult 1.25

clear: ## Remove all injected faults
	./bin/pulsectl fault clear

demo: ## End-to-end demo: baseline -> fault -> detection -> issue -> idempotency
	./scripts/demo.sh
