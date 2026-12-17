# Opt-in ConstructDB collection service (/v2). This is not the legacy /v1 app.
# Volumes are kept. `make down` does not delete them.

ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
COMPOSE := -f tests/lakecontract/compose.yaml -f tests/lakecontract/compose.collections.yaml
UI_COMPOSE := $(COMPOSE) -f tests/lakecontract/compose.ui.yaml
ENV_ARGS := --env-file .local/collection.env
ifneq ($(wildcard $(ROOT)/.env),)
ENV_ARGS := --env-file .env $(ENV_ARGS)
endif

.DEFAULT_GOAL := help

.PHONY: demo-generate demo-load demo-test demo-dashboard
demo-generate:
	cd $(ROOT) && python3 scripts/integration_demo.py generate

demo-load:
	cd $(ROOT) && python3 scripts/integration_demo.py load

demo-test:
	cd $(ROOT) && python3 -m unittest discover -s scripts -p test_integration_demo.py -v

demo-dashboard:
	cd $(ROOT) && python3 scripts/integration_demo_dashboard.py

.PHONY: help ensure-env build up down seed logs ps ui-build ui-up ui-test ui-acceptance ui-u1-acceptance ui-u2-acceptance ui-u3-acceptance ui-u4-acceptance ui-u5-acceptance ui-u9-scripted-acceptance ui-u9-hosted-acceptance ui-u9-acceptance ui-u10-acceptance ui-u11-acceptance ui-u12-acceptance ui-u13-acceptance

help:
	@echo "make up     Build and start the local /v2 service on http://127.0.0.1:8091"
	@echo "make seed   Load artificial users, devices, and software"
	@echo "make demo-load Load realistic synthetic Entra, Okta, Intune and Defender data into the running app"
	@echo "make demo-generate / demo-test Generate or validate the integration demo without services"
	@echo "make down   Stop containers and keep data volumes"
	@echo "make logs   Follow the API logs"
	@echo "make ps     Show Compose status"
	@echo "make ui-up  Build and start ConstructDB plus the UI on http://127.0.0.1:8092"
	@echo "make ui-test Run UI host and browser unit checks"
	@echo "make ui-acceptance Run U0 live proxy, separate-database and tenant-boundary gates"
	@echo "make ui-u1-acceptance Seed and verify the live U1 graph/details catalog"
	@echo "make ui-u2-acceptance Verify live U2 CAS edits, actor identity, audit and browser flows"
	@echo "make ui-u3-acceptance Verify live U3 screen-aware chat, exact tools, history and usage"
	@echo "make ui-u4-acceptance Verify live U4 chat writes, confirmation boundaries and v2 parity"
	@echo "make ui-u5-acceptance Verify live U5 result-bound persisted chat widgets"
	@echo "make ui-u9-scripted-acceptance Run U0-U8 component, build and deterministic browser qualification"
	@echo "make ui-u9-hosted-acceptance Run the separate configured hosted-model release journey"
	@echo "make ui-u9-acceptance Run both U9 qualification paths"
	@echo "make ui-u10-acceptance Verify bounded per-user memory, proposal confirmation and forget"
	@echo "make ui-u11-acceptance Verify markdown skills, thread attach/detach and confirmation authority"
	@echo "make ui-u12-acceptance Verify tenant-local grants, read-only shared chats and isolated forks"
	@echo "make ui-u13-acceptance Verify durable thread overrides, Auto effort reasons and exact usage rollups"

ensure-env:
	@cd $(ROOT) && python3 scripts/collection_local.py ensure-env

build: ensure-env
	cd $(ROOT) && docker compose $(COMPOSE) --profile test $(ENV_ARGS) build preflight
	cd $(ROOT) && docker compose $(COMPOSE) --profile collections $(ENV_ARGS) build collections

up: build
	cd $(ROOT) && docker compose $(COMPOSE) --profile collections $(ENV_ARGS) up -d catalog
	cd $(ROOT) && docker compose $(COMPOSE) --profile collections $(ENV_ARGS) run --rm collections-init
	cd $(ROOT) && docker compose $(COMPOSE) --profile collections $(ENV_ARGS) up -d collections
	cd $(ROOT) && python3 scripts/collection_local.py wait

down: ensure-env
	cd $(ROOT) && docker compose $(COMPOSE) --profile collections $(ENV_ARGS) down

seed: ensure-env
	cd $(ROOT) && python3 scripts/collection_local.py seed

logs: ensure-env
	cd $(ROOT) && docker compose $(COMPOSE) --profile collections $(ENV_ARGS) logs -f collections

ps: ensure-env
	cd $(ROOT) && docker compose $(COMPOSE) --profile collections $(ENV_ARGS) ps

ui-build: build
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui $(ENV_ARGS) build ui

ui-up: up ui-build
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui $(ENV_ARGS) up -d ui
	cd $(ROOT) && python3 scripts/collection_local.py wait-ui

ui-test:
	cd $(ROOT) && GOCACHE=/tmp/json-storage-go-cache go test ./internal/uihost ./cmd/constructdb-ui
	cd $(ROOT)/ui && npm test
	cd $(ROOT)/ui && npm run lint
	cd $(ROOT)/ui && npm run build

ui-acceptance: export PLANNER_PROVIDER := disabled
ui-acceptance: export EMBEDDING_PROVIDER := disabled
ui-acceptance: ui-up
	cd $(ROOT) && python3 scripts/ui_u0_acceptance.py

ui-u1-acceptance: export PLANNER_PROVIDER := disabled
ui-u1-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u1-acceptance: ui-up
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py

ui-u2-acceptance: export PLANNER_PROVIDER := disabled
ui-u2-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u2-acceptance: ui-u1-acceptance
	cd $(ROOT) && python3 scripts/ui_u2_acceptance.py
	cd $(ROOT)/ui && UI_LIVE_BASE_URL=http://127.0.0.1:$${UI_PORT:-8092} npm run test:e2e

ui-u3-acceptance: export PLANNER_PROVIDER := llama_cpp
ui-u3-acceptance: export PLANNER_MODEL := ui-fixture-agent
ui-u3-acceptance: export PLANNER_BASE_URL := http://llama:8080/v1
ui-u3-acceptance: export PLANNER_API_KEY := qualification-only
ui-u3-acceptance: export PLANNER_ALLOW_REMOTE := false
ui-u3-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u3-acceptance: ui-up
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui --profile ui-chat-fixture $(ENV_ARGS) up -d llama
	cd $(ROOT) && python3 scripts/ui_u3_acceptance.py
	cd $(ROOT)/ui && UI_LIVE_BASE_URL=http://127.0.0.1:$${UI_PORT:-8092} UI_U3_LIVE=1 npm run test:e2e

ui-u4-acceptance: export PLANNER_PROVIDER := llama_cpp
ui-u4-acceptance: export PLANNER_MODEL := ui-fixture-agent
ui-u4-acceptance: export PLANNER_BASE_URL := http://llama:8080/v1
ui-u4-acceptance: export PLANNER_API_KEY := qualification-only
ui-u4-acceptance: export PLANNER_ALLOW_REMOTE := false
ui-u4-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u4-acceptance: ui-up
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui --profile ui-chat-fixture $(ENV_ARGS) up -d llama
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py
	cd $(ROOT) && python3 scripts/ui_u4_acceptance.py
	cd $(ROOT)/ui && UI_LIVE_BASE_URL=http://127.0.0.1:$${UI_PORT:-8092} UI_U3_LIVE=1 UI_U4_LIVE=1 npm run test:e2e

ui-u5-acceptance: export PLANNER_PROVIDER := llama_cpp
ui-u5-acceptance: export PLANNER_MODEL := ui-fixture-agent
ui-u5-acceptance: export PLANNER_BASE_URL := http://llama:8080/v1
ui-u5-acceptance: export PLANNER_API_KEY := qualification-only
ui-u5-acceptance: export PLANNER_ALLOW_REMOTE := false
ui-u5-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u5-acceptance: ui-up
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui --profile ui-chat-fixture $(ENV_ARGS) up -d llama
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py
	cd $(ROOT) && python3 scripts/ui_u5_acceptance.py
	cd $(ROOT)/ui && UI_LIVE_BASE_URL=http://127.0.0.1:$${UI_PORT:-8092} UI_U3_LIVE=1 UI_U5_LIVE=1 npm run test:e2e

ui-u9-scripted-acceptance:
	cd $(ROOT) && GOCACHE=/tmp/json-storage-go-cache go test ./...
	cd $(ROOT)/ui && npm test
	cd $(ROOT)/ui && npm run lint
	cd $(ROOT)/ui && npm run build
	cd $(ROOT)/ui && npm run test:e2e

ui-u9-hosted-acceptance: export PLANNER_PROVIDER := openai
ui-u9-hosted-acceptance: export PLANNER_ALLOW_REMOTE := true
ui-u9-hosted-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u9-hosted-acceptance: export COLLECTION_BACKGROUND_WORKERS := none
ui-u9-hosted-acceptance: ui-up
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py
	cd $(ROOT) && python3 scripts/ui_u9_hosted_acceptance.py

ui-u9-acceptance: ui-u9-scripted-acceptance ui-u9-hosted-acceptance

ui-u10-acceptance: export PLANNER_PROVIDER := llama_cpp
ui-u10-acceptance: export PLANNER_MODEL := ui-fixture-agent
ui-u10-acceptance: export PLANNER_BASE_URL := http://llama:8080/v1
ui-u10-acceptance: export PLANNER_API_KEY := qualification-only
ui-u10-acceptance: export PLANNER_ALLOW_REMOTE := false
ui-u10-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u10-acceptance: export COLLECTION_BACKGROUND_WORKERS := all
ui-u10-acceptance: ui-up
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui --profile ui-chat-fixture $(ENV_ARGS) up -d llama
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py
	cd $(ROOT) && python3 scripts/ui_u10_acceptance.py

ui-u11-acceptance: export PLANNER_PROVIDER := llama_cpp
ui-u11-acceptance: export PLANNER_MODEL := ui-fixture-agent
ui-u11-acceptance: export PLANNER_BASE_URL := http://llama:8080/v1
ui-u11-acceptance: export PLANNER_API_KEY := qualification-only
ui-u11-acceptance: export PLANNER_ALLOW_REMOTE := false
ui-u11-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u11-acceptance: export COLLECTION_BACKGROUND_WORKERS := all
ui-u11-acceptance: ui-up
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui --profile ui-chat-fixture $(ENV_ARGS) up -d llama
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py
	cd $(ROOT) && python3 scripts/ui_u11_acceptance.py

ui-u12-acceptance: export PLANNER_PROVIDER := llama_cpp
ui-u12-acceptance: export PLANNER_MODEL := ui-fixture-agent
ui-u12-acceptance: export PLANNER_BASE_URL := http://llama:8080/v1
ui-u12-acceptance: export PLANNER_API_KEY := qualification-only
ui-u12-acceptance: export PLANNER_ALLOW_REMOTE := false
ui-u12-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u12-acceptance: export COLLECTION_BACKGROUND_WORKERS := all
ui-u12-acceptance: export UI_BEARER_IDENTITIES_JSON := [{"token":"u12-user-b-token-0000000000000001","tenant_id":"","user_id":"u12-user-b"},{"token":"u12-user-c-token-0000000000000001","tenant_id":"","user_id":"u12-user-c"}]
ui-u12-acceptance: export COLLECTION_API_BEARER_TOKENS_JSON := ["u12-user-b-token-0000000000000001","u12-user-c-token-0000000000000001"]
ui-u12-acceptance: ui-up
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui --profile ui-chat-fixture $(ENV_ARGS) up -d llama
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py
	cd $(ROOT) && python3 scripts/ui_u12_acceptance.py

ui-u13-acceptance: export PLANNER_PROVIDER := llama_cpp
ui-u13-acceptance: export PLANNER_MODEL := ui-fixture-agent
ui-u13-acceptance: export PLANNER_BASE_URL := http://llama:8080/v1
ui-u13-acceptance: export PLANNER_API_KEY := qualification-only
ui-u13-acceptance: export PLANNER_ALLOW_REMOTE := false
ui-u13-acceptance: export EMBEDDING_PROVIDER := disabled
ui-u13-acceptance: export COLLECTION_BACKGROUND_WORKERS := all
ui-u13-acceptance: ui-up
	cd $(ROOT) && docker compose $(UI_COMPOSE) --profile collections --profile ui --profile ui-chat-fixture $(ENV_ARGS) up -d llama
	cd $(ROOT) && python3 scripts/ui_u1_acceptance.py
	cd $(ROOT) && python3 scripts/ui_u13_acceptance.py
