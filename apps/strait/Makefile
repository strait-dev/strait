.PHONY: build test lint vet mutation-test preflight deploy deploy-staging
.PHONY: test-integration-fast test-integration-clean
.PHONY: dev dev-up dev-down dev-status dev-logs dev-clean
.PHONY: loadtest-server loadtest-quick loadtest-throughput
.PHONY: loadtest-concurrency loadtest-endurance loadtest-chaos loadtest-errors
.PHONY: loadtest-all loadtest-report loadtest-unit loadtest-flush
.PHONY: loadtest-chaos-stack-up loadtest-chaos-stack-down
.PHONY: proto

DEV_COMPOSE = docker compose -f ../../docker-compose.base.yml -f docker-compose.yml

proto: ## Regenerate gRPC Go code from .proto sources (requires buf, protoc-gen-go, protoc-gen-go-grpc)
	buf generate
	cp internal/api/grpc/proto/worker/v1/worker.pb.go internal/api/grpc/proto/workerv1/worker.pb.go
	cp internal/api/grpc/proto/worker/v1/worker_grpc.pb.go internal/api/grpc/proto/workerv1/worker_grpc.pb.go
	rm -rf internal/api/grpc/proto/worker

build:
	go build ./...

test:
	go test ./...

test-race:
	go test -race -timeout=60s ./...

test-integration:
	go test -race -tags=integration -timeout=20m ./internal/store ./internal/queue ./internal/pubsub ./internal/e2e

test-integration-fast:
	./scripts/test-integration-fast.sh --all

test-integration-clean:
	./scripts/test-integration-clean.sh

lint:
	./scripts/lint-go.sh

vet:
	go vet ./...

mutation-test:
	@if [ -z "$(PKG)" ]; then \
		echo "Usage: make mutation-test PKG=./internal/errors"; \
		exit 2; \
	fi
	./scripts/mutation-test.sh $(PKG)

vulncheck:
	govulncheck ./...

preflight: vet lint build test

deploy: preflight ## Deploy using the infra repo
	@echo "Deploy via the infra repo: https://github.com/strait-dev/infra"
	@echo "Trigger the appropriate deploy workflow from that repo."

# ──────────────────────────────────────────────
# Local Development
# ──────────────────────────────────────────────
#
# Quick start (one command, local orchestration stack):
#
#   make dev
#
# This starts Postgres, Redis, Sequin, and the Strait server. Strait is
# orchestration-only: job code runs in customer HTTP endpoints or connected
# worker-mode clients.
#
# Commands:
#   make dev          Start the full Strait stack
#   make dev-up       Start Postgres, Redis, Sequin, and Strait
#   make dev-status   Show Docker Compose service status
#   make dev-logs     Show Docker Compose service logs
#   make dev-clean    Stop dependencies and remove local volumes
#   make dev-down     Stop dependencies

DEV_ENV = \
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
	REDIS_URL="redis://localhost:16379" \
	SEQUIN_BASE_URL="http://localhost:7376" \
	SEQUIN_CONSUMER_NAME="strait-cdc" \
	INTERNAL_SECRET="local-dev-internal-secret-change-me" \
	JWT_SIGNING_KEY="local-dev-jwt-signing-key-change-me-32chars" \
	ALLOW_PRIVATE_ENDPOINTS=true \
	CORS_ALLOWED_ORIGINS="*" \
	PORT=8080

dev: dev-up

dev-up:
	@echo "Starting Strait stack..."
	@$(DEV_COMPOSE) --profile core up --build --wait -d
	@echo ""
	@echo "Strait stack ready:"
	@echo "  API:      http://localhost:8080"
	@echo "  Postgres: localhost:15432 (strait/strait)"
	@echo "  Redis:    localhost:16379"
	@echo "  Sequin:   http://localhost:7376"

dev-down:
	@$(DEV_COMPOSE) --profile core down
	@echo "All infrastructure stopped."

dev-status:
	@echo "=== Docker Compose ==="
	@$(DEV_COMPOSE) --profile core ps 2>/dev/null || echo "Not running. Run: make dev-up"

dev-logs:
	@$(DEV_COMPOSE) --profile core logs --tail=200

dev-clean:
	@$(DEV_COMPOSE) --profile core --profile debug --profile observability down -v
	@echo "Local development infrastructure cleaned up."

# ──────────────────────────────────────────────
# Load Testing
# ──────────────────────────────────────────────

LOADTEST_PORT ?= 7676

LOADTEST_ENV = \
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
	REDIS_URL="redis://localhost:16379" \
	SEQUIN_BASE_URL="http://localhost:7376" \
	SEQUIN_CONSUMER_NAME="strait-cdc" \
	INTERNAL_SECRET="loadtest-secret-that-is-long-enough" \
	JWT_SIGNING_KEY="loadtest-jwt-signing-key-at-least-32-chars" \
	ALLOW_PRIVATE_ENDPOINTS=true \
	RATE_LIMIT_REQUESTS=100000 \
	TRIGGER_RATE_LIMIT_REQUESTS=100000 \
	PORT=$(LOADTEST_PORT)

LOADTEST_RUN = \
	LOADTEST_STRAIT_URL=http://localhost:$(LOADTEST_PORT) \
	INTERNAL_SECRET="loadtest-secret-that-is-long-enough" \
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
	REDIS_URL="redis://localhost:16379" \
	SEQUIN_BASE_URL="http://localhost:7376" \
	SEQUIN_CONSUMER_NAME="strait-cdc"

loadtest-server:
	$(LOADTEST_ENV) go run ./cmd/strait

loadtest-quick:
	$(LOADTEST_RUN) LOADTEST_QUICK=true go test -tags=loadtest -run TestQuickValidation -timeout 15m -v ./internal/loadtest/...

loadtest-throughput:
	$(LOADTEST_RUN) go test -tags=loadtest -run TestThroughputCeiling -timeout 2h -v ./internal/loadtest/...

loadtest-concurrency:
	$(LOADTEST_RUN) go test -tags=loadtest -run TestConcurrencyCeiling -timeout 1h -v ./internal/loadtest/...

loadtest-endurance:
	$(LOADTEST_RUN) LOADTEST_DURATION=24h go test -tags=loadtest -run TestEndurance -timeout 26h -v ./internal/loadtest/...

loadtest-chaos:
	$(LOADTEST_RUN) go test -tags=loadtest -run TestChaosAll -timeout 4h -v ./internal/loadtest/...

# The chaos scenarios SIGKILL and restart containers by exact name, so they need
# Postgres, Redis, and Strait each in its own container. Postgres, Redis, and
# Sequin share a Docker network (Sequin's config names the host "postgres");
# Strait runs with host networking so it reaches the harness's test endpoint on
# 127.0.0.1. Strait restarts on failure like the self-host compose service: a
# docker kill counts as a manual stop, so only the scenario's docker start
# brings it back, but a crash on startup (Sequin not ready yet) is retried.
# Stop the dev stack first: it uses the same container names and ports.
CHAOS_STRAIT_BIN = .strait/loadtest/strait
CHAOS_NETWORK = strait-chaos
CHAOS_SEQUIN_TOKEN = loadtest-sequin-api-token

# wait_until polls a shell condition once a second and fails the target when it
# is still false after the given number of seconds:
# $(call wait_until,<what>,<seconds>,<condition>).
define wait_until
@i=0; until $(3); do \
		i=$$((i + 1)); \
		if [ $$i -ge $(2) ]; then echo "timed out after $(2)s waiting for $(1)" >&2; exit 1; fi; \
		sleep 1; \
	done
endef

loadtest-chaos-stack-up:
	docker network inspect $(CHAOS_NETWORK) >/dev/null 2>&1 || docker network create $(CHAOS_NETWORK)
	docker run -d --name strait-postgres --network $(CHAOS_NETWORK) --network-alias postgres -p 15432:5432 \
		-e POSTGRES_USER=strait -e POSTGRES_PASSWORD=strait -e POSTGRES_DB=strait \
		-v $(CURDIR)/../../packages/configs/postgres-init.sql:/docker-entrypoint-initdb.d/01-sequin.sql:ro \
		postgres:18-alpine -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10 \
		-c max_connections=100 -c shared_buffers=256MB
	docker run -d --name strait-redis --network $(CHAOS_NETWORK) --network-alias redis -p 16379:6379 redis:8-alpine
	CGO_ENABLED=0 go build -o $(CHAOS_STRAIT_BIN) ./cmd/strait
	$(call wait_until,postgres,90,docker exec strait-postgres pg_isready -U strait -d strait -h 127.0.0.1 >/dev/null 2>&1)
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" STRAIT_ENV=development \
		$(CHAOS_STRAIT_BIN) migrate up
	docker exec -i strait-postgres psql -U strait -d strait -v ON_ERROR_STOP=1 -q < ../../packages/configs/postgres-init.sql
	docker run -d --name strait-sequin --network $(CHAOS_NETWORK) -p 7376:7376 \
		-e PG_HOSTNAME=postgres -e PG_PORT=5432 -e PG_USERNAME=strait -e PG_PASSWORD=strait -e PG_DATABASE=strait \
		-e REDIS_URL=redis://redis:6379 -e SEQUIN_API_TOKEN=$(CHAOS_SEQUIN_TOKEN) \
		-e SECRET_KEY_BASE=tONJRnB3NMPNPSbvLsKzE/r6lklVO+04MfFNWPBzBtBt2G5H0rrn8bwdHcRXiSQ3 \
		-e VAULT_KEY=Gw1VfMPCshBaUeXrOvIPFTVtW/d5xlv93F7BPfVo7Ys= \
		-e CONFIG_FILE_PATH=/etc/sequin/config.yml \
		-v $(CURDIR)/../../packages/configs/sequin.yml:/etc/sequin/config.yml:ro \
		sequin/sequin:v0.14.6
	$(call wait_until,sequin,120,curl -sf http://localhost:7376/health >/dev/null)
	docker run -d --name strait-api --network host --restart on-failure \
		-v $(CURDIR)/$(CHAOS_STRAIT_BIN):/usr/local/bin/strait:ro \
		-e STRAIT_ENV=development -e MODE=all \
		-e DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
		-e REDIS_URL="redis://localhost:16379" \
		-e SEQUIN_BASE_URL="http://localhost:7376" -e SEQUIN_CONSUMER_NAME=strait-cdc \
		-e SEQUIN_API_TOKEN=$(CHAOS_SEQUIN_TOKEN) -e SEQUIN_DATABASE_NAME=strait-db \
		-e INTERNAL_SECRET="loadtest-secret-that-is-long-enough" \
		-e JWT_SIGNING_KEY="loadtest-jwt-signing-key-at-least-32-chars" \
		-e ENCRYPTION_KEY=0123456789abcdef0123456789abcdef \
		-e SECRET_ENCRYPTION_KEY=abcdef0123456789abcdef0123456789 \
		-e ALLOW_PRIVATE_ENDPOINTS=true \
		-e RATE_LIMIT_REQUESTS=100000 -e TRIGGER_RATE_LIMIT_REQUESTS=100000 \
		-e PORT=$(LOADTEST_PORT) \
		alpine:3.23 strait
	$(call wait_until,strait-api,120,curl -sf http://localhost:$(LOADTEST_PORT)/health >/dev/null)
	@echo "Chaos stack ready: strait-api on :$(LOADTEST_PORT), strait-postgres on :15432, strait-redis on :16379"

loadtest-chaos-stack-down:
	-docker rm -f -v strait-api strait-sequin strait-redis strait-postgres
	-docker network rm $(CHAOS_NETWORK)

loadtest-errors:
	$(LOADTEST_RUN) go test -tags=loadtest -run TestErrorScenarios -timeout 1h -v ./internal/loadtest/...

loadtest-all: loadtest-quick loadtest-throughput loadtest-concurrency

loadtest-flush:
	@echo "Flushing queued and running load test runs..."
	@docker exec $$(docker ps -q --filter "ancestor=postgres:18-alpine" | head -1) psql -U strait -d strait -c "DELETE FROM job_runs WHERE status IN ('queued', 'running') AND project_id = 'cab3c4ba-e78d-79e8-a699-16c59ce34f4b';"
	@echo "Done. Queue is clear."

loadtest-report:
	go run -tags=loadtest ./internal/loadtest/cmd/report -input internal/loadtest/loadtest-results/ -html loadtest-results/report.html -json loadtest-results/report.json

loadtest-unit:
	go test -tags=loadtest -run "TestReport|TestMetrics|TestLatency|TestChaosVerdict|TestSummarizeOutcomes|TestClockSkewVerdict|TestDUR|TestTrafficSpike|TestTriggerJobRun" -timeout 60s -v ./internal/loadtest/...
