.PHONY: build run test race lint docker

build:
	go build -o bin/waserver ./cmd/waserver

run: build
	./bin/waserver

test:
	go test ./...

race:
	CGO_ENABLED=1 go test -race ./...

lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)

docker:
	docker compose up -d --build
