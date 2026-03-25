## SolidState — top-level Makefile
## Requires: Go 1.22+, golangci-lint

BINARY     := solidstate
KONSOLE    := konsole
BUILD_DIR  := ./bin
CMD        := ./cmd/solidstate
KONSOLE_CMD:= ./cmd/konsole
VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS    := -ldflags "-X main.version=$(VERSION)"
GOFLAGS    :=

.PHONY: all build build-konsole clean test test-race test-cover lint fmt vet tidy run run-konsole help

all: lint test build build-konsole  ## Run lint, test, and build (default target)

## ---- Build ---------------------------------------------------------------- ##

build:                 ## Compile the solidstate binary into ./bin/
	@mkdir -p $(BUILD_DIR)
	go build $(LDFLAGS) $(GOFLAGS) -o $(BUILD_DIR)/$(BINARY) $(CMD)
	@echo "Built $(BUILD_DIR)/$(BINARY) ($(VERSION))"

build-konsole:         ## Compile the konsole client into ./bin/
	@mkdir -p $(BUILD_DIR)
	go build $(LDFLAGS) $(GOFLAGS) -o $(BUILD_DIR)/$(KONSOLE) $(KONSOLE_CMD)
	@echo "Built $(BUILD_DIR)/$(KONSOLE) ($(VERSION))"

## ---- Testing -------------------------------------------------------------- ##

test:                  ## Run all tests (no race detector)
	go test ./... -count=1 -timeout 120s

test-race:             ## Run all tests with the race detector
	go test -race ./... -count=1 -timeout 120s

test-cover:            ## Run tests and emit coverage HTML
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

## ---- Code quality --------------------------------------------------------- ##

lint:                  ## Run golangci-lint (install: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest)
	golangci-lint run ./...

fmt:                   ## Format all Go source files
	gofmt -w -s .

vet:                   ## Run go vet
	go vet ./...

tidy:                  ## Tidy and verify the module graph
	go mod tidy
	go mod verify

## ---- Dev helpers ---------------------------------------------------------- ##

run:                   ## Start the server with development defaults
	go run $(CMD) server --log-format text --log-level debug

run-konsole:           ## Launch the Konsole interactive client
	go run $(KONSOLE_CMD)

clean:                 ## Remove build artefacts
	rm -rf $(BUILD_DIR) coverage.out coverage.html

help:                  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'
