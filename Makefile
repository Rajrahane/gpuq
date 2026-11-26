VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
PKG     := github.com/Rajrahane/gpuq/internal/version
LDFLAGS := -s -w -X $(PKG).Version=$(VERSION) -X $(PKG).Commit=$(COMMIT) -X $(PKG).Date=$(DATE)

.PHONY: build test lint fmt vet tidy demo docker clean

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/gpuq ./cmd/gpuq

test:
	go test -race -cover ./...

vet:
	go vet ./...

lint:
	golangci-lint run

fmt:
	gofmt -s -w .

tidy:
	go mod tidy

demo: build
	./bin/gpuq --fake nodes
	./bin/gpuq --fake fit --gpus 4
	./bin/gpuq --fake submit -f examples/job.yaml --dry-run

docker:
	docker build --build-arg VERSION=$(VERSION) -t gpuq:$(VERSION) .

clean:
	rm -rf bin dist
