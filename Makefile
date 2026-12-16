SEEDS ?= 20
PKG ?= ./...
NODE ?= store1
HOURS ?= 72

.PHONY: lint test itest smoke sim bench soak build image migrate-up up down logs psql reset ci cover

lint:
	golangci-lint run ./...

test:
	go test -race -count=1 ./...

itest:
	go test -race -count=1 -tags integration $(PKG)

smoke:
	go test -count=1 -tags smoke ./test/smoke/...

sim:
	go run ./internal/sim/cmd/sim -seeds $(SEEDS) $(if $(SEED),-seed $(SEED),)

bench:
	go test -run '^$$' -bench . -benchmem -tags integration ./...

soak:
	go run ./internal/sim/cmd/sim -soak -hours $(HOURS)

build:
	CGO_ENABLED=0 go build -o bin/hubsync ./cmd/hubsync

image:
	docker build -t hubsync:dev .

migrate-up:
	go run ./cmd/hubsync admin migrate up

up:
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

ci: lint test itest image smoke
	$(MAKE) sim SEEDS=20
