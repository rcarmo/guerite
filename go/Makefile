PYTHON ?= python3
GO ?= go
RECEIPTS ?= /tmp/guerite-go-scenario-receipts
COVERPROFILE ?= /tmp/guerite-go-coverage.out

.PHONY: check lint test build parity scenarios replay mutations coverage

check: lint test build

lint:
	$(GO) vet ./...

test:
	$(GO) test ./...

build:
	$(GO) build ./...

parity:
	GUERITE_PYTHON="$(PYTHON)" $(GO) test -count=1 -v -run '^TestPython(Policy|Recovery|Persistence|Settings|Event|Schedule|Scan|Create)Parity$$' ./...

scenarios:
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	$(GO) build -o "$$tmp/guerite" ./cmd/guerite; \
	$(PYTHON) tools/scenarios.py --binary "$$tmp/guerite" --receipts "$(RECEIPTS)"
replay:
	GO="$(GO)" PYTHON="$(PYTHON)" bash tools/http-replay.sh
mutations:
	GO="$(GO)" $(PYTHON) tools/mutation-check.py --receipts "$(RECEIPTS)"

coverage:
	GUERITE_PYTHON="$(PYTHON)" $(GO) test -count=1 -coverpkg=./... -coverprofile="$(COVERPROFILE)" ./...
	$(GO) tool cover -func="$(COVERPROFILE)"
