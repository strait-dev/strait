.PHONY: build test lint vet guards mutation-test preflight deploy deploy-staging
.PHONY: test-integration-fast test-integration-clean
.PHONY: dev dev-up dev-down dev-status dev-logs dev-clean
.PHONY: loadtest-server loadtest-quick loadtest-throughput
.PHONY: loadtest-concurrency loadtest-endurance loadtest-chaos loadtest-errors
.PHONY: loadtest-all loadtest-report loadtest-unit loadtest-flush
.PHONY: loadtest-chaos-stack-up loadtest-chaos-stack-down
.PHONY: proto proto-release
.PHONY: specs
.PHONY: freshness

DEV_COMPOSE = docker compose -f ../../docker-compose.base.yml -f docker-compose.yml

proto: ## Regenerate gRPC Go code from .proto sources (requires buf)
	buf generate

proto-release: proto ## Record the protocol as released: the buf breaking baseline, the fixtures, the docs tables
	buf build --exclude-source-info -o testdata/protocol/baseline.binpb
	go run ./cmd/protocompat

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

guards: ## Run the source checks that no test of the changed package reaches
	./scripts/guards.sh

specs: ## Model-check the TLA+ specs (requires everystate)
	./scripts/check-specs.sh

mutation-test:
	@if [ -z "$(PKG)" ]; then \
		echo "Usage: make mutation-test PKG=./internal/errors"; \
		exit 2; \
	fi
	./scripts/mutation-test.sh $(PKG)

vulncheck:
	govulncheck ./...

freshness: ## Check that Go and every module are at their latest release (needs the module proxy)
	STRAIT_CHECK_LATEST=1 go test -count=1 -run 'TestTOOL05[56]' -v ./internal/docscheck/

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
# This starts Postgres, Redis, and the Strait server. Strait is
# orchestration-only: job code runs in customer HTTP endpoints or connected
# worker-mode clients.
#
# Commands:
#   make dev          Start the full Strait stack
#   make dev-up       Start Postgres, Redis, and Strait
#   make dev-status   Show Docker Compose service status
#   make dev-logs     Show Docker Compose service logs
#   make dev-clean    Stop dependencies and remove local volumes
#   make dev-down     Stop dependencies

DEV_ENV = \
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
	REDIS_URL="redis://localhost:16379" \
	INTERNAL_SECRET="local-dev-internal-secret-change-me" \
	JWT_SIGNING_KEY="local-dev-jwt-signing-key-change-me-32chars" \
	ENCRYPTION_KEY="0123456789abcdef0123456789abcdef" \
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
	STRAIT_ENV=development \
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
	REDIS_URL="redis://localhost:16379" \
	INTERNAL_SECRET="loadtest-secret-that-is-long-enough" \
	JWT_SIGNING_KEY="loadtest-jwt-signing-key-at-least-32-chars" \
	ENCRYPTION_KEY="0123456789abcdef0123456789abcdef" \
	ALLOW_PRIVATE_ENDPOINTS=true \
	RATE_LIMIT_REQUESTS=100000 \
	TRIGGER_RATE_LIMIT_REQUESTS=100000 \
	PORT=$(LOADTEST_PORT)

LOADTEST_RUN = \
	LOADTEST_STRAIT_URL=http://localhost:$(LOADTEST_PORT) \
	INTERNAL_SECRET="loadtest-secret-that-is-long-enough" \
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
	REDIS_URL="redis://localhost:16379"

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
# Postgres, Redis, and Strait each in its own container. Postgres and Redis
# share a Docker network; Strait runs with host networking so it reaches the
# harness's test endpoint on 127.0.0.1. Strait restarts on failure like the
# self-host compose service: a docker kill counts as a manual stop, so only the
# scenario's docker start brings it back, but a crash on startup is retried.
# Stop the dev stack first: it uses the same container names and ports.
# The Postgres data directory sits on its own ext4 image, so the disk_full
# scenario can fill it for real without filling this machine's disk. The image
# is sparse, and the container is privileged only to mount it.
CHAOS_STRAIT_BIN = .strait/loadtest/strait
CHAOS_NETWORK = strait-chaos
CHAOS_DISK_VOLUME = strait-chaos-disk
CHAOS_DISK_SIZE ?= 24G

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
	docker run --rm -v $(CHAOS_DISK_VOLUME):/chaos-disk postgres:19.0 \
		sh -c 'apt-get update -qq && apt-get install -y -qq --no-install-recommends e2fsprogs >/dev/null && truncate -s $(CHAOS_DISK_SIZE) /chaos-disk/postgres.ext4 && \
		mkfs.ext4 -q -F -m 0 -i 262144 -E lazy_itable_init=0,lazy_journal_init=0 /chaos-disk/postgres.ext4'
	docker run -d --name strait-postgres --network $(CHAOS_NETWORK) --network-alias postgres -p 15432:5432 \
		--privileged --restart on-failure \
		-e POSTGRES_USER=strait -e POSTGRES_PASSWORD=strait -e POSTGRES_DB=strait \
		-v $(CURDIR)/../../packages/configs/postgres-init.sql:/docker-entrypoint-initdb.d/01-roles.sql:ro \
		-v $(CHAOS_DISK_VOLUME):/chaos-disk --entrypoint sh \
		postgres:19.0 -c 'mount -o loop /chaos-disk/postgres.ext4 /var/lib/postgresql && \
		exec docker-entrypoint.sh postgres -c max_connections=100 -c shared_buffers=256MB'
	docker run -d --name strait-redis --network $(CHAOS_NETWORK) --network-alias redis -p 16379:6379 redis:8.12.2-alpine
	CGO_ENABLED=0 go build -o $(CHAOS_STRAIT_BIN) ./cmd/strait
	$(call wait_until,postgres,90,docker exec strait-postgres pg_isready -U strait -d strait -h 127.0.0.1 >/dev/null 2>&1)
	DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" STRAIT_ENV=development \
		$(CHAOS_STRAIT_BIN) migrate up
	docker run -d --name strait-api --network host --restart on-failure \
		-v $(CURDIR)/$(CHAOS_STRAIT_BIN):/usr/local/bin/strait:ro \
		-e STRAIT_ENV=development -e MODE=all \
		-e DATABASE_URL="postgres://strait:strait@localhost:15432/strait?sslmode=disable" \
		-e REDIS_URL="redis://localhost:16379" \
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
	-docker rm -f -v strait-api strait-redis strait-postgres
	-docker network rm $(CHAOS_NETWORK)
	-docker volume rm $(CHAOS_DISK_VOLUME)

loadtest-errors:
	$(LOADTEST_RUN) go test -tags=loadtest -run TestErrorScenarios -timeout 1h -v ./internal/loadtest/...

loadtest-all: loadtest-quick loadtest-throughput loadtest-concurrency

loadtest-flush:
	@echo "Flushing queued and running load test runs..."
	@docker exec $$(docker ps -q --filter "ancestor=postgres:19.0" | head -1) psql -U strait -d strait -c "DELETE FROM job_runs WHERE status IN ('queued', 'running') AND project_id = 'cab3c4ba-e78d-79e8-a699-16c59ce34f4b';"
	@echo "Done. Queue is clear."

loadtest-report:
	go run -tags=loadtest ./internal/loadtest/cmd/report -input internal/loadtest/loadtest-results/ -html loadtest-results/report.html -json loadtest-results/report.json

loadtest-unit:
	go test -tags=loadtest -run "TestReport|TestMetrics|TestLatency|TestChaosVerdict|TestSummarizeOutcomes|TestClockSkewVerdict|TestDUR|TestTrafficSpike|TestTriggerJobRun|TestWorkerFleet" -timeout 120s -v ./internal/loadtest/...
