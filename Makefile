.PHONY: build test race vet run fmt-check benchmark docker-up docker-down

BENCH_DURATION ?= 500ms
BENCH_WARMUP ?= 100ms
BENCH_ROUNDS ?= 3

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

fmt-check:
	gofmt -l .

run:
	go run ./cmd/broker -config configs/gomq.yaml

benchmark:
	go run ./cmd/benchmark -duration $(BENCH_DURATION) -warmup $(BENCH_WARMUP) -rounds $(BENCH_ROUNDS) -out docs/benchmark-results.json -markdown docs/benchmark.md

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down
