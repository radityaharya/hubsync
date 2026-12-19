SEEDS ?= 20
ADV_SEEDS ?= 1
PKG ?= ./...

# The compose stack runs hubsync as the host user so it can read the 0600 dev
# secrets that scripts/dev-secrets.sh creates.
export HS_DEV_UID ?= $(shell id -u)
export HS_DEV_GID ?= $(shell id -g)
NODE ?= store1
HOURS ?= 72
VERSION ?= dev

.PHONY: bench-check lint test itest itest-pg-up itest-pg-down itest-shared itest-versions smoke sim sim-db sim-adversarial bench soak build web web-if-present release version docs-check obs-check image migrate-up up down logs psql reset ci cover restore-rehearsal bench-full ha fuzz demo demo-down upgrade-test

lint:
	golangci-lint run ./...
	@files=$$(gofmt -l .); if [ -n "$$files" ]; then echo "unformatted Go files:"; echo "$$files"; exit 1; fi

.PHONY: dev-secrets
dev-secrets:
	scripts/dev-secrets.sh

test: dev-secrets
	go test -race -count=1 ./...

# RACE=0 drops -race (CI runs the race detector on one PostgreSQL version only).
RACE ?= 1
# ITEST_GROUP splits itest for parallel CI jobs: core, apply-sim, e2e or cluster.
ITEST_CLUSTER = ./test/ha/... ./test/upgrade/... ./test/chaos/...
ifeq ($(ITEST_GROUP),core)
PKG = ./cmd/... $(shell go list -e -tags integration ./internal/... | grep -v -e '/internal/apply$$' -e '/internal/sim')
else ifeq ($(ITEST_GROUP),apply-sim)
PKG = ./internal/apply/... ./internal/sim/...
else ifeq ($(ITEST_GROUP),e2e)
PKG = $(shell go list -e -tags integration ./test/... | grep -v -e '/test/ha$$' -e '/test/upgrade$$' -e '/test/chaos$$')
else ifeq ($(ITEST_GROUP),cluster)
PKG = $(ITEST_CLUSTER)
endif
ITEST_TIMEOUT ?= 25m
itest: dev-secrets
	go test $(if $(filter 1,$(RACE)),-race,) -count=1 -timeout $(ITEST_TIMEOUT) -tags integration $(PKG)

itest-pg-up:
	scripts/itest-shared.sh up

itest-pg-down:
	scripts/itest-shared.sh down

# One shared Postgres for all packages instead of one container per package.
# -p 4 limits parallel test binaries. KEEP=1 leaves the container running.
itest-shared:
	@set -e; \
	trap 'if [ "$${KEEP:-}" != 1 ]; then scripts/itest-shared.sh down; fi' EXIT; \
	dsn=$$(scripts/itest-shared.sh up); \
	HS_PG_DSN="$$dsn" go test -race -count=1 -tags integration -p 4 $(PKG)

# Run the shared integration suite against several Postgres majors, one after
# another, each on its own port starting at HS_PG_PORT (default 56421).
# Example: make itest-versions VERSIONS="14 16 17" PKG="./internal/outbox/..."
VERSIONS ?= 14 16 18
itest-versions:
	@set -e; port="$${HS_PG_PORT:-56421}"; for v in $(VERSIONS); do \
		echo "== Postgres $$v on port $$port"; \
		HS_PG_VERSION="$$v" HS_PG_PORT="$$port" $(MAKE) itest-shared PKG="$(PKG)"; \
		port=$$((port + 1)); \
	done

# Hub restore rehearsal (test/restore): live hub + spokes, snapshot, restore,
# admin rewind/backfill/reload. Uses the shared Postgres unless HS_PG_DSN is set.
restore-rehearsal:
	$(MAKE) itest-shared PKG=./test/restore/...

smoke: dev-secrets
	go test -v -count=1 -timeout 20m -tags smoke ./test/smoke/...

# In-memory skeleton only: builds the deterministic world and runs the invariant
# stubs (no workload, no database). CI's real short simulation is `make sim-db`.
sim:
	go run ./internal/sim/cmd/sim -seeds $(SEEDS) $(if $(SEED),-seed $(SEED),)

# Adversarial simulator scenarios against real Postgres (Docker/testcontainers or
# HS_PG_DSN). Every scenario is a regression gate for a fixed bug (origin
# forgery, future updated_at, LWW behind-clock, pause/resume purge loss,
# replica-role capture and TRUNCATE bypass, backfill stale image). SEEDS controls how many seeds the
# fuzzing scenarios run (default 1 per scenario to keep the shared Docker host
# small; replay with SEED via HS_SIM_SEED).
sim-adversarial:
	HS_SIM_SEEDS=$(if $(filter command line environment,$(origin SEEDS)),$(SEEDS),$(ADV_SEEDS)) $(if $(SEED),HS_SIM_SEED=$(SEED),) go test -count=1 -tags integration -run '^TestAdversarial_' -timeout 25m ./internal/sim/...

# Real-Postgres simulator: runs RunDB for seeds 1..N against the Postgres server
# named by HS_PG_DSN (a server DSN; each seed creates and drops its own hub and
# spoke databases on that server). HS_SIM_STOCKTAKE_LINES scales the stocktake
# burst (default 5000 lines). Each seed prints its fired/planned fault ratio
# and fails with F0_fault_coverage when below MIN_FIRED (CLI default 0.75).
# Example with the shared test container:
#   HS_PG_PORT=55514 scripts/itest-shared.sh up
#   HS_PG_DSN=postgres://postgres:postgres@127.0.0.1:55514/postgres?sslmode=disable make sim-db SEEDS=3
# CI runs this in the short-simulation job of .github/workflows/ci.yml (3 seeds,
# PostgreSQL 18 service) and in nightly.yml (20 seeds, 6 spokes). Replay a
# failing seed with `make sim-db SEEDS=1 SEED=<n>`.
sim-db:
	go run ./internal/sim/cmd/sim -db -seeds $(SEEDS) $(if $(SEED),-seed $(SEED),) $(if $(SPOKES),-spokes $(SPOKES),) $(if $(MIN_FIRED),-min-fired $(MIN_FIRED),)

bench:
	go test -run '^$$' -bench . -benchmem -tags 'integration bench' ./...

# Performance assertions (overhead ratios, commit ceiling, fast-path speedup).
# They need a quiet machine, so they are not part of itest; the Benchmarks
# workflow runs them on a GitHub runner.
bench-check: dev-secrets
	go test -count=1 -timeout 30m -tags 'integration bench' ./test/bench/ ./internal/apply/ ./internal/hub/ -run '^(TestCaptureRowOverhead|TestCommitTicketCeilingExceeds500|TestApplyingOverhead_HubApplyPath|TestApply_FastPathThroughput|TestPull_BatchThroughput|TestHubApply_Throughput|TestM4Bench_.*)$$' -v

# Soak driver: runs for HOURS of real time (fractional allowed, e.g. 0.25)
# against the Postgres server named by HS_PG_DSN (or DSN=...). Defaults from
# internal/sim/soak.go: 20 spokes, 1h epochs, 24h nights, at most 15m between
# faults. Overrides: DURATION (real duration, overrides HOURS), SPOKES, SEED,
# NIGHT_INTERVAL, EPOCH, FAULT_INTERVAL, OPS, MIN_FIRED, DSN.
# See docs/runbooks/soak.md.
soak:
	go run ./internal/sim/cmd/sim -soak -hours $(HOURS) $(if $(DURATION),-duration $(DURATION),) $(if $(SPOKES),-spokes $(SPOKES),) $(if $(SEED),-seed $(SEED),) $(if $(NIGHT_INTERVAL),-night-interval $(NIGHT_INTERVAL),) $(if $(EPOCH),-epoch $(EPOCH),) $(if $(FAULT_INTERVAL),-fault-interval $(FAULT_INTERVAL),) $(if $(OPS),-ops $(OPS),) $(if $(MIN_FIRED),-min-fired $(MIN_FIRED),) $(if $(DSN),-dsn $(DSN),)

web:
	scripts/build-web.sh

# One-command demo fleet: a throwaway Postgres container with a hub database
# and one database per spoke, a plaintext hub with the console enabled, N
# agents, generated traffic and seeded console states (paused, failing,
# disconnected, LWW conflict). State, logs and pidfiles live under
# /tmp/hubsync/demo. Stop with `make demo-down`; verify with
# `scripts/demo-fleet.sh --check`. See docs/runbooks/demo-fleet.md.
demo:
	SPOKES="$(SPOKES)" PG_PORT="$(PG_PORT)" HUB_PORT="$(HUB_PORT)" ADMIN_PORT="$(ADMIN_PORT)" scripts/demo-fleet.sh start

# Stop only the processes named by pidfiles under /tmp/hubsync/demo and
# remove the demo Postgres container (and its databases).
demo-down:
	PG_PORT="$(PG_PORT)" scripts/demo-fleet.sh down

# Only rebuild the embedded web app when web/ exists; a checkout without the
# web app still builds with the built-in "not built" console page.
web-if-present:
	@if [ -d web ]; then $(MAKE) web; fi

build: web-if-present
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION) -X main.commit=$(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)" -o bin/hubsync ./cmd/hubsync

release:
	VERSION="$(VERSION)" scripts/release.sh

version:
	@go run -ldflags "-X main.version=$(VERSION)" ./cmd/hubsync --version

docs-check:
	scripts/gen-cli-docs.sh --check
	scripts/docs-links-check.sh
	scripts/docs-commands-check.sh
	scripts/docs-freshness-check.sh

obs-check:
	scripts/obs-check.sh

image:
	docker build -t hubsync:dev .

migrate-up:
	go run ./cmd/hubsync admin migrate up

up: dev-secrets
	docker compose -f deploy/docker-compose.yml up -d --wait

down:
	docker compose -f deploy/docker-compose.yml down

logs:
	docker compose -f deploy/docker-compose.yml logs -f

psql:
	docker compose -f deploy/docker-compose.yml exec pg-$(NODE) psql -U postgres

reset:
	docker compose -f deploy/docker-compose.yml down -v
	$(MAKE) up

cover:
	go test -coverprofile=cover.out ./internal/outbox/... ./internal/apply/... ./internal/wire/... ./internal/route/... ./internal/capture/...
	go tool cover -func=cover.out | tail -1

# Local mirror of the PR stages. Its simulation stage is the in-memory skeleton;
# CI's short simulation is `make sim-db` against a PostgreSQL service.
ci: lint test itest image smoke
	$(MAKE) sim SEEDS=20

bench-full:
	scripts/bench-full.sh

# Hub HA failover integration test: starts its own primary/standby
# streaming-replication pair with docker (HS_HA_PORT_BASE, default 29930).
ha:
	go test -count=1 -tags integration -timeout 20m ./test/ha/...

# Native Go fuzz targets for every parser and decoder of untrusted or operator
# input, run one after the other (go test -fuzz accepts one target per run).
# FUZZTIME is the time per target. See docs/runbooks/fuzzing.md.
FUZZTIME ?= 30s
FUZZ_TARGETS = \
	wire:FuzzDecoder wire:FuzzDecoderTruncated wire:FuzzDecodeJSONBodies \
	wire:FuzzHelloRequest wire:FuzzDecodeError wire:FuzzErrorEnvelopeRoundTrip \
	wire:FuzzNegotiate wire:FuzzCompressFraming wire:FuzzDecompressGarbage \
	wire:FuzzRowRoundTrip \
	route:FuzzBuildPredicate route:FuzzBuildPredicateNoMatch \
	syncconf:FuzzParse syncconf:FuzzFilterTokens \
	config:FuzzConfigParse config:FuzzConfigEnvOverride \
	outbox:FuzzStreamRowEncoding outbox:FuzzWithPredicate outbox:FuzzLastErrorText \
	load:FuzzRewriteFilter load:FuzzQuoteTable load:FuzzValidSnapshotID

fuzz:
	@set -e; for t in $(FUZZ_TARGETS); do \
		pkg=$${t%%:*}; name=$${t##*:}; \
		echo "== fuzz $$pkg $$name ($(FUZZTIME))"; \
		go test -run='^$$' -fuzz="^$$name$$" -fuzztime=$(FUZZTIME) ./internal/$$pkg; \
	done

# Upgrade and rollback rehearsal with real processes: a previous-release binary
# (built from the commit pinned in test/upgrade) and the current binary against
# real Postgres (shared container, own port via HS_PG_PORT). See
# docs/runbooks/upgrade.md. Example: HS_PG_PORT=56241 make upgrade-test
upgrade-test:
	$(MAKE) itest-shared PKG=./test/upgrade/...
