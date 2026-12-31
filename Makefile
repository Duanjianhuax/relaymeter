BINARY := relaymeter
VERSION ?= dev

.PHONY: build run test cover lint vet tidy clean web docker

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BINARY) ./cmd/relaymeter

run:
	go run ./cmd/relaymeter

# Build the embedded ops console into internal/admin/dist, then the binary picks
# it up via //go:embed. Run `make build` afterwards to embed fresh assets.
web:
	cd web && npm ci && npm run build

test:
	go test ./...

cover:
	go test -cover ./...

vet:
	go vet ./...

lint:
	golangci-lint run

tidy:
	go mod tidy

clean:
	rm -f $(BINARY)

docker:
	docker build -f deploy/Dockerfile -t $(BINARY):$(VERSION) .
