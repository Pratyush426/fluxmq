.PHONY: all build test test-race clean run demo

all: build test

build:
	go build -o bin/broker.exe ./cmd/broker
	go build -o bin/fluxmq-cli.exe ./cmd/fluxmq-cli

test:
	go test -v ./internal/... ./pkg/...

test-race:
	go test -v -race ./internal/... ./pkg/...

clean:
	rm -rf bin/ data/

run: build
	./bin/broker.exe
