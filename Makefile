.PHONY: build worker api seed reset demo agent test ui open help

# Default target: list available recipes.
help:
	@echo "ChronoGraph make targets:"
	@echo "  build   — compile every binary under cmd/ into ./bin"
	@echo "  api     — run the HTTP server + embedded UI (http://localhost:8080)"
	@echo "  worker  — run the projection worker (consumes JetStream)"
	@echo "  seed    — load demo SRE incident data"
	@echo "  reset   — drop and re-run migrations"
	@echo "  ui      — open http://localhost:8080 in your browser"
	@echo "  demo    — seed + run the Gemini agent against payment-api"
	@echo "  agent   — run the Gemini agent (override ENTITY=foo to pick another)"
	@echo "  test    — go test ./..."

build:
	@mkdir -p bin
	go build -o bin/chronograph ./cmd/chronograph
	go build -o bin/worker      ./cmd/worker
	go build -o bin/agent       ./cmd/agent

api:
	go run ./cmd/chronograph api

worker:
	go run ./cmd/worker

seed:
	go run ./cmd/chronograph seed

reset:
	go run ./cmd/chronograph seed --reset

# M11 demo: seed fresh data, then ask Claude to triage the payment-api blast radius.
# Assumes the API server and worker are already running (`make api` + `make worker`
# in separate panes). The seed step is idempotent against --reset on a clean slate.
ENTITY ?= payment-api
API    ?= http://localhost:8080

demo: seed agent

agent:
	@[ -n "$$GEMINI_API_KEY" ] || (echo "GEMINI_API_KEY not set — get one free at https://aistudio.google.com/apikey" && exit 1)
	go run ./cmd/agent -entity=$(ENTITY) -api=$(API)

test:
	go test ./...

# Opens the embedded UI. macOS uses `open`; Linux uses `xdg-open`.
ui:
	@(open http://localhost:8080 2>/dev/null) || \
		(xdg-open http://localhost:8080 2>/dev/null) || \
		echo "open http://localhost:8080 in your browser"
