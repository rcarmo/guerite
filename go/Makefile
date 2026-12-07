PYTHON ?= python3
GO ?= go

.PHONY: check lint test build parity

check: lint test build

lint:
	$(GO) vet ./...

test:
	$(GO) test ./...

build:
	$(GO) build ./...

parity:
	GUERITE_PYTHON="$(PYTHON)" $(GO) test -count=1 -v -run '^TestPython(Policy|Recovery|Persistence|Settings|Event)Parity$$' ./...
