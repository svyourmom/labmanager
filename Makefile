# labmanager — build process.
#
# Per-story gates:   make check          (fmt + vet + test + shellcheck)
# Milestone gates:   make lint && make test-e2e-pxe && make docker
#
# See PRD.json -> verification and PROMPT.md for the execution contract.

GO ?= go

.PHONY: all setup build fmt vet test shellcheck check lint test-e2e-pxe docker clean

all: build

setup: ## Install toolchain dependencies (Alpine-first; see scripts/bootstrap.sh)
	./scripts/bootstrap.sh

build: ## Build labmanagerd + labmanagerctl into bin/
	@mkdir -p bin
	$(GO) build -o bin/labmanagerd ./cmd/labmanagerd
	$(GO) build -o bin/labmanagerctl ./cmd/labmanagerctl

fmt: ## Fail if any Go file is not gofmt-clean (matches the CI fmt gate)
	@unformatted=$$(gofmt -l . 2>/dev/null); \
	if [ -n "$$unformatted" ]; then echo "Not gofmt'd:"; echo "$$unformatted"; exit 1; fi

vet: ## Static analysis: go vet ./...
	$(GO) vet ./...

test: ## Unit + integration tests with race detector
	$(GO) test -race -timeout 120s ./...

shellcheck: ## Lint all shell files (worker init, scripts)
	@command -v shellcheck >/dev/null 2>&1 || { echo "shellcheck not installed — run 'make setup'" >&2; exit 1; }
	@files=$$(find worker scripts -type f \( -name '*.sh' -o -name 'init' \) 2>/dev/null || true); \
	if [ -z "$$files" ]; then echo "no shell files found — nothing to check"; else shellcheck $$files; fi

check: fmt vet test shellcheck ## Per-story backpressure gates (all must exit 0)

lint: ## Milestone gate: golangci-lint
	golangci-lint run ./...

test-e2e-pxe: ## Milestone gate: headless QEMU + OVMF PXE suite
	@echo "test-e2e-pxe: QEMU+OVMF harness not implemented yet — lands with the e2e milestone (after US-006)." >&2
	@exit 1

docker: ## Milestone gate: single-container packaging (needs a container runtime)
	docker build -t labmanagerd:test .

clean:
	rm -rf bin/ worker/build/
	$(GO) clean -testcache