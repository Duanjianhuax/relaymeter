BINARY := relaymeter
VERSION ?= dev
DIST := dist
PLATFORMS := linux/amd64 linux/arm64 darwin/arm64
LINT_BASELINE := d7fbfb6ad8ba8e72f6c2e75cc6a1baf28ada6d0b

# Overridable so the release guard can be exercised without a real web build:
# `WEB_CMD=true make release` leaves the current dist/index.html in place.
WEB_CMD ?= cd web && npm ci && npm run build

.PHONY: build run test cover lint vet tidy clean web docker release check-dist

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BINARY) ./cmd/relaymeter

run:
	go run ./cmd/relaymeter

# Build the embedded ops console into internal/admin/dist, then the binary picks
# it up via //go:embed. Run `make build` afterwards to embed fresh assets.
web:
	$(WEB_CMD)

# Guard: a release binary must not embed the placeholder console.
check-dist:
	@if grep -q "run make web" internal/admin/dist/index.html; then \
		echo "dist 是占位页，先跑 make web" >&2; \
		exit 1; \
	fi

release: web check-dist
	@echo "==> relaying $(VERSION) ($(PLATFORMS))"
	@mkdir -p $(DIST)
	@set -e; \
	for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; \
		out=$(DIST)/$(BINARY)-$(VERSION)-$$os-$$arch; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -trimpath \
			-ldflags "-s -w -X main.version=$(VERSION)" -o $$out ./cmd/relaymeter; \
		echo "  built $$out  ($$(wc -c < $$out) bytes)"; \
	done

test:
	go test ./...

cover:
	go test -cover ./...

vet:
	go vet ./...

# Gate: fail only on issues introduced after the M4 baseline; pre-existing
# issues are tracked in docs/lint.md and cleaned up in M6.
lint:
	golangci-lint run --new-from-rev=$(LINT_BASELINE) ./...

lint-all:
	golangci-lint run ./...

tidy:
	go mod tidy

clean:
	rm -f $(BINARY)
	rm -rf $(DIST)

docker:
	docker build -f deploy/Dockerfile -t $(BINARY):$(VERSION) .
