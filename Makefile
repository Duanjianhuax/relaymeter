BINARY := relaymeter
VERSION ?= dev

.PHONY: build run test cover lint vet tidy clean web docker

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BINARY) ./cmd/relaymeter

run:
	go run ./cmd/relaymeter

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
