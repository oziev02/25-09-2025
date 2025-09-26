BINARY=bin/downloaderd
PKG=./cmd/downloaderd

.PHONY: build run test fmt vet tidy

build:
	go build -o $(BINARY) $(PKG)

run:
	go run $(PKG) --addr :8080 --data-dir ./var/data --concurrency 6

test:
	go test ./... -race -count=1

fmt:
	gofmt -s -w .

vet:
	go vet ./...

tidy:
	go mod tidy
