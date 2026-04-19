.PHONY: all build test run clean docker lint load-test

all: build

build:
	go mod tidy
	go build -o bin/pipeline ./cmd/pipeline

test:
	go test -v -race -count=1 ./...

run: build
	./bin/pipeline

clean:
	rm -rf bin/

docker:
	docker compose up --build

lint:
	golangci-lint run ./...

# --- load testing with vegeta ---
load-test:
	@echo "Publishing 5K events/sec for 30s…"
	./vegeta/attack.sh
