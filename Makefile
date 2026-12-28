.PHONY: build test race vet run fmt-check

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