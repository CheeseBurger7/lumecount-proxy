.PHONY: build test lint dist

build:
	go build -o bin/lumecount-proxy ./cmd/lumecount-proxy

test:
	go test -race ./...

lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run gofmt -w ." && exit 1)
	go vet ./...
	golangci-lint run ./...

# Cross-compiles the proxy with checksums into dist/$(VERSION).
# Usage: make dist VERSION=v1.2.3
dist:
	scripts/build.sh $(VERSION)
